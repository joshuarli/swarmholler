"""Bibliographic fields and exact claims for the February 2026 snapshot."""

from collections.abc import Iterator, Mapping
from dataclasses import dataclass

from catalog_types import object_fields, text_field

FAMILIES = ("aarecords", "aarecords_journals", "aarecords_metadata")
FIELDS = ("title", "author", "publisher", "year", "edition_varia", "content_type")
DISPLAY = {field + suffix for field in FIELDS for suffix in ("_best", "_additional")} | {
    "language_codes", "most_likely_language_codes", "language_codes_detected"}
LOOKUP = {"search_" + name for name in (*FIELDS, "most_likely_language_code", "doi", "isbn13")}
TECHNICAL = {"aacid", "filepath", "server_path", "ipfs_cid", "crc32", "sha1", "sha256",
             "oclc_library", "oclc_library_name", "oclc_library_code"}
LIST_IDS = {"dois": "doi", "isbn13s": "isbn13", "isbn10s": "isbn10",
            "issns": "issn", "oclc_ids": "oclc", "pmids": "pmid", "lccns": "lccn",
            "openlibrary_ids": "ol", "md5s": "md5"}


@dataclass(frozen=True)
class Coordinate:
    collection: str
    shard: int
    line: int

    def __post_init__(self) -> None:
        if (self.collection not in FAMILIES or type(self.shard) is not int
                or not 0 <= self.shard < 12 or type(self.line) is not int or self.line < 1):
            raise ValueError("Invalid source coordinate")


def strings(value: object) -> Iterator[str]:
    if value is None:
        return
    if isinstance(value, str):
        yield value
        return
    if not isinstance(value, list):
        raise TypeError("Expected identifier text or list")
    for item in value:
        if not isinstance(item, str):
            raise TypeError("Expected identifier text")
        yield item


def projected_claims(row: Mapping[str, object]) -> Iterator[tuple[str, str]]:
    for column, scheme in LIST_IDS.items():
        for value in strings(row[column]):
            yield scheme, value
    extra = row["catalog_ids"]
    if not isinstance(extra, list):
        raise TypeError("Expected catalog_ids list")
    for group in extra:
        fields = object_fields(group)
        scheme = text_field(fields, "scheme")
        for value in strings(fields["values"]):
            yield scheme, value


@dataclass(frozen=True)
class Core:
    origin: Coordinate
    record_id: str
    display: dict[str, object]
    search: dict[str, object]
    identifiers: dict[str, object]

    def claims(self) -> Iterator[tuple[str, str]]:
        for scheme, values in self.identifiers.items():
            for value in strings(values):
                yield scheme, value
        for scheme in ("doi", "isbn13"):
            for value in strings(self.search.get("search_" + scheme)):
                yield scheme, value

    def preferred(self, field: str) -> str:
        for value in (self.display.get(field + "_best"), self.search.get("search_" + field)):
            if value:
                if not isinstance(value, str):
                    raise TypeError(f"Expected text for {field}")
                return value
        return ""

    def keys(self) -> Iterator[tuple[str, str]]:
        yield "id", self.record_id
        for scheme, value in self.claims():
            if value:
                yield "claim:" + scheme, value.strip().lower() if scheme == "doi" else value


def core(raw: object, origin: Coordinate) -> Core:
    envelope = object_fields(raw)
    if envelope["_index"] != f"{origin.collection}__{origin.shard}":
        raise ValueError("Unexpected source shard")
    source = object_fields(envelope["_source"])
    rid = text_field(envelope, "_id")
    if not rid or source["id"] != rid:
        raise ValueError("Inconsistent source ID")
    data = object_fields(source["file_unified_data"])
    search = object_fields(source.get("search_only_fields", {}))
    ids = object_fields(data["identifiers_unified"])
    return Core(origin, rid, {k: data[k] for k in sorted(DISPLAY & data.keys())},
                {k: search[k] for k in sorted(LOOKUP & search.keys())},
                {k: ids[k] for k in sorted(ids.keys() - TECHNICAL)})
