"""Classify incremental bibliographic records against an immutable catalog base."""

from collections.abc import Iterable, Iterator, Mapping, Sequence
from copy import deepcopy
from dataclasses import dataclass
from enum import Enum

from scry_lookup import parse_doi

STRONG_IDENTIFIERS = frozenset({
    "arxiv", "dblp", "doi", "isbn10", "isbn13", "openalex", "pmid",
})
IDENTITY_DISPLAY_FIELDS = ("title_best", "author_best", "year_best")
IDENTITY_SEARCH_FIELDS = ("search_title", "search_author", "search_year")


class Kind(str, Enum):
    NEW = "new"
    ENRICHMENT = "enrichment"
    CORRECTION = "correction"
    DUPLICATE = "duplicate"
    AMBIGUOUS = "ambiguous"


@dataclass(frozen=True, kw_only=True)
class SourceRef:
    source: str
    snapshot: str
    record_id: str

    def __post_init__(self) -> None:
        for name, value in (("source", self.source), ("snapshot", self.snapshot),
                            ("record_id", self.record_id)):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"Missing {name} for continuity record")


@dataclass(frozen=True)
class Record:
    display: Mapping[str, object]
    search: Mapping[str, object]
    identifiers: Mapping[str, object]

    def __post_init__(self) -> None:
        for name, value in (("display", self.display), ("search", self.search),
                            ("identifiers", self.identifiers)):
            if not isinstance(value, Mapping):
                raise TypeError(f"{name} must be a mapping")


@dataclass(frozen=True)
class BaseRecord:
    ref: str
    record: Record

    def __post_init__(self) -> None:
        if not isinstance(self.ref, str) or not self.ref.strip():
            raise ValueError("Missing base record reference")


@dataclass(frozen=True)
class SourceRecord:
    ref: SourceRef
    record: Record


@dataclass(frozen=True)
class Conflict:
    field: str
    base: object
    source: object


@dataclass(frozen=True)
class Patch:
    display: Mapping[str, object]
    search: Mapping[str, object]
    identifiers: Mapping[str, tuple[str, ...]]


@dataclass(frozen=True)
class Reconciliation:
    source: SourceRef
    kind: Kind
    candidates: tuple[str, ...]
    patch: Patch | None = None
    conflicts: tuple[Conflict, ...] = ()
    base: BaseRecord | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.source, SourceRef):
            raise TypeError("Reconciliation requires a source reference")
        if not isinstance(self.kind, Kind):
            raise ValueError("Invalid reconciliation kind")
        if self.kind is Kind.NEW:
            if (self.candidates or self.base is not None or self.conflicts
                    or self.patch is None
                    or not (self.patch.display or self.patch.search or self.patch.identifiers)):
                raise ValueError("Invalid new-record reconciliation")
            return
        if self.kind is Kind.AMBIGUOUS:
            if not self.candidates or self.base is not None or self.patch is not None:
                raise ValueError("Invalid ambiguous reconciliation")
            return
        if len(self.candidates) != 1 or self.base is None:
            raise ValueError("Matched reconciliation requires one base record")
        if self.base.ref != self.candidates[0]:
            raise ValueError("Matched reconciliation base must be the candidate")
        if self.kind is Kind.ENRICHMENT:
            if self.patch is None or self.conflicts:
                raise ValueError("Invalid enrichment reconciliation")
            if not (self.patch.display or self.patch.search or self.patch.identifiers):
                raise ValueError("Enrichment reconciliation requires a patch")
        elif self.kind is Kind.CORRECTION:
            if (self.patch is None or not self.conflicts
                    or not (self.patch.display or self.patch.search or self.patch.identifiers)):
                raise ValueError("Invalid correction reconciliation")
        elif self.kind is Kind.DUPLICATE:
            if self.patch is not None or self.conflicts:
                raise ValueError("Invalid duplicate reconciliation")


def canonical_claim(scheme: str, value: str) -> tuple[str, str]:
    scheme = scheme.strip().lower()
    if not scheme:
        raise ValueError("Identifier scheme must not be empty")
    value = value.strip()
    if not value:
        raise ValueError("Identifier value must not be empty")
    if scheme == "doi":
        parsed = parse_doi(value)
        if parsed is None:
            raise ValueError("Invalid DOI identifier")
        value = parsed
    elif scheme in ("isbn10", "isbn13"):
        value = value.replace("-", "").replace(" ", "").upper()
    if not value:
        raise ValueError("Identifier value must not be empty")
    return scheme, value


def _claim_values(value: object) -> Iterator[str]:
    if isinstance(value, str):
        yield value
        return
    if not isinstance(value, Sequence):
        raise TypeError("Expected identifier text or sequence")
    for item in value:
        if not isinstance(item, str):
            raise TypeError("Expected identifier text")
        yield item


def claims(record: Record) -> Iterator[tuple[str, str, str]]:
    for scheme, value in record.identifiers.items():
        for item in _claim_values(value):
            if item.strip():
                canonical = canonical_claim(scheme, item)
                yield canonical[0], canonical[1], item.strip()


def match_keys(record: Record) -> frozenset[tuple[str, str]]:
    return frozenset((scheme, value) for scheme, value, _raw in claims(record))


def _normalized(value: object) -> str:
    if value is None:
        return ""
    if not isinstance(value, str):
        raise TypeError("Expected text identity value")
    return " ".join(value.casefold().split())


def _identity_matches(base: Record, source: Record) -> bool:
    sections = (
        (base.display, source.display, IDENTITY_DISPLAY_FIELDS),
        (base.search, source.search, IDENTITY_SEARCH_FIELDS),
    )
    for base_fields, source_fields, fields in sections:
        for field in fields:
            left = _normalized(base_fields.get(field))
            right = _normalized(source_fields.get(field))
            if left and right and left == right:
                return True
    return False


def _asserted_fields(source: Mapping[str, object]) -> dict[str, object]:
    return {key: deepcopy(value) for key, value in source.items() if value is not None}


def _diff_fields(base: Mapping[str, object], source: Mapping[str, object],
                 prefix: str, patch: dict[str, object],
                 conflicts: list[Conflict]) -> None:
    for key, value in source.items():
        if value is None:
            continue
        path = f"{prefix}.{key}"
        if key not in base or base[key] is None:
            patch[key] = deepcopy(value)
        elif base[key] != value:
            conflicts.append(Conflict(path, deepcopy(base[key]), deepcopy(value)))
            patch[key] = deepcopy(value)


def _group_claims(record: Record,
                  exclude: frozenset[tuple[str, str]] = frozenset()
                  ) -> dict[str, tuple[str, ...]]:
    grouped: dict[str, list[str]] = {}
    seen: set[tuple[str, str]] = set()
    for scheme, canonical, raw in claims(record):
        key = (scheme, canonical)
        if key in exclude or key in seen:
            continue
        seen.add(key)
        grouped.setdefault(scheme, []).append(raw)
    return {scheme: tuple(values) for scheme, values in grouped.items()}


def _candidate_references(records: Iterable[BaseRecord]) -> tuple[BaseRecord, ...]:
    return tuple(sorted(records, key=lambda item: item.ref))


def reconcile(source: SourceRecord, candidates: Iterable[BaseRecord]) -> Reconciliation:
    keys = match_keys(source.record)
    matched = _candidate_references(
        candidate for candidate in candidates if keys & match_keys(candidate.record)
    )
    if not matched:
        return Reconciliation(
            source.ref,
            Kind.NEW,
            (),
            Patch(
                _asserted_fields(source.record.display),
                _asserted_fields(source.record.search),
                _group_claims(source.record),
            ),
        )
    if len(matched) > 1:
        return Reconciliation(
            source.ref, Kind.AMBIGUOUS, tuple(item.ref for item in matched),
        )
    base = matched[0]
    display_patch: dict[str, object] = {}
    search_patch: dict[str, object] = {}
    conflicts: list[Conflict] = []
    _diff_fields(base.record.display, source.record.display, "display",
                 display_patch, conflicts)
    _diff_fields(base.record.search, source.record.search, "search",
                 search_patch, conflicts)
    identifiers = _group_claims(source.record, match_keys(base.record))
    if conflicts:
        shared = keys & match_keys(base.record)
        strong = any(scheme in STRONG_IDENTIFIERS for scheme, _value in shared)
        if not strong and not _identity_matches(base.record, source.record):
            return Reconciliation(
                source.ref,
                Kind.AMBIGUOUS,
                (base.ref,),
                conflicts=tuple(conflicts),
            )
        return Reconciliation(
            source.ref,
            Kind.CORRECTION,
            (base.ref,),
            Patch(display_patch, search_patch, identifiers),
            tuple(conflicts),
            base,
        )
    if display_patch or search_patch or identifiers:
        return Reconciliation(
            source.ref,
            Kind.ENRICHMENT,
            (base.ref,),
            Patch(display_patch, search_patch, identifiers),
            (),
            base,
        )
    return Reconciliation(source.ref, Kind.DUPLICATE, (base.ref,), base=base)
