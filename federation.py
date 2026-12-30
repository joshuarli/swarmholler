"""One search across installed catalogs, with an explicit remote option."""

import importlib
import re
from collections.abc import Iterable, Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from itertools import zip_longest
from pathlib import Path
from typing import Protocol, TypeGuard, TypeVar

import aa_dois
import metadata_core

ROOT = Path(__file__).resolve().parent
LOCAL = {
    "native": "native_aa",
    "books": "swarmholler",
    "libgen": "libgen",
    "zlib3": "zlib3",
    "iacr": "papers",
    "arxiv": "arxiv_index",
    "metadata": "metadata_core",
}
DATABASES = {
    k: ROOT / (("arxiv" if k == "arxiv" else v) + ".db") for k, v in LOCAL.items()
    if k != "metadata"
}


Hit = dict[str, object]


class BookSearch(Protocol):
    def __call__(
        self, q: str = "", title: str = "", author: str = "",
        offset: int = 0, limit: int = 40,
    ) -> object: ...


def _is_hit(raw: object) -> TypeGuard[Hit]:
    return isinstance(raw, dict) and all(isinstance(key, str) for key in raw)


def _hit(raw: object) -> Hit:
    if not _is_hit(raw):
        raise ValueError("Expected a catalog hit with string keys")
    return raw


def _is_hit_list(raw: object) -> TypeGuard[list[Hit]]:
    return isinstance(raw, list) and all(_is_hit(row) for row in raw)


def _hits(raw: object) -> list[Hit]:
    if not _is_hit_list(raw):
        raise ValueError("Expected a catalog result list")
    return raw

def installed() -> list[str]:
    catalogs = [key for key, path in DATABASES.items() if path.is_file()]
    if metadata_core.installed():
        catalogs.append("metadata")
    return catalogs


HitT = TypeVar("HitT", bound=Mapping[str, object])


def merge(groups: Iterable[Iterable[HitT]]) -> Iterator[HitT]:
    seen: set[object] = set()
    for batch in zip_longest(*groups, fillvalue=None):
        for hit in batch:
            if not hit:
                continue
            key = (hit["source_id"] if "source_line" in hit else
                   hit.get("md5") or hit.get("record_id") or hit["source_id"])
            if key not in seen:
                seen.add(key)
                yield hit


def local(
    book_search: BookSearch | None, catalog: str, q: str = "", title: str = "",
    author: str = "", offset: int = 0, limit: int = 40,
) -> list[Hit]:
    def run(key: str) -> list[Hit]:
        query = (
            book_search
            if key == "books"
            else importlib.import_module(LOCAL[key]).search
        )
        if query is None:
            raise TypeError("Books search is unavailable")
        return _hits(query(
            q,
            title,
            author,
            0 if catalog == "all" else offset,
            limit + offset if catalog == "all" else limit,
        ))

    if q.lower().startswith("md5:"):
        q = q[4:]
    if catalog == "all" and not (title or author):
        import scimag
        from scry_lookup import parse_doi

        if doi := parse_doi(q):
            rows = run("native") if DATABASES["native"].is_file() else []
            if "metadata" in installed():
                rows.extend(run("metadata"))
            for r in scimag.lookup(doi):
                if any(h.get("md5") == r["md5"] for h in rows):
                    continue
                rows.append(
                    dict(
                        source_id="scimag:" + str(r["scimag_id"]),
                        doi=doi,
                        url="https://doi.org/" + doi,
                        md5=r["md5"],
                        title=doi,
                        format="pdf",
                    )
                )
            if not rows and aa_dois.contains(doi):
                rows.append(
                    dict(
                        source_id="scihub:" + doi,
                        title=doi,
                        doi=doi,
                        url="https://doi.org/" + doi,
                    )
                )
            return rows[offset : offset + limit]
    if catalog == "all":
        available = installed()
        if not available:
            raise ValueError("No catalogs installed")
        with ThreadPoolExecutor(max_workers=4) as pool:
            rows = list(merge(pool.map(run, available)))
        return rows[offset : offset + limit]
    if catalog not in installed():
        raise ValueError("Build the selected index first")
    return run(catalog)


def remote(
    q: str, title: str, author: str, limit: int,
    family: str = "all", content_type: str | None = None,
) -> list[Hit]:
    from scry_lookup import lookup, parse_doi

    if family != "all":
        return _hits(lookup(q, title, author, limit, family, content_type))
    families = ["journals"] if parse_doi(q) else ["files", "journals", "metadata"]
    if re.fullmatch(r"(?:md5:)?[a-f0-9]{32}", q, re.I):
        families = ["files", "journals"]

    def run(f: str) -> list[Hit]:
        return _hits(lookup(q, title, author, limit, f, content_type))

    with ThreadPoolExecutor(max_workers=3) as pool:
        return list(merge(pool.map(run, families)))[:limit]


def sources(book_search: BookSearch | None, digest: str) -> list[Hit]:
    """Return exact hash matches only. Keep reported hashes separate."""
    import archive_map

    hits: list[Hit] = []
    if DATABASES["books"].is_file() and (ROOT / "releases.db").is_file():
        if book_search is None:
            raise TypeError("Books search is unavailable")
        hits.extend(r for r in _hits(book_search(digest, limit=-1)) if r.get("btih"))
    if DATABASES["zlib3"].is_file():
        import zlib3

        hits.extend(
            r for r in _hits(zlib3.search(digest)) if r.get("btih") and r.get("md5") == digest
        )
    from releases import libgen_release, native_releases

    if DATABASES["native"].is_file():
        import native_aa

        for row in native_aa.search(digest):
            hits.extend(_hit(hit) for hit in native_releases(row))
    if DATABASES["libgen"].is_file():
        import libgen

        for row in libgen.search(digest):
            mapped = libgen_release(row)
            if mapped:
                hits.append(_hit(mapped))
    for r in archive_map.lookup(digest):
        hits.append(dict(
            r, source_id=f"file:{r['btih']}:{r['index']}", format=r["extension"],
        ))
    return hits


def enrich(rows: list[Hit], book_search: BookSearch | None) -> list[Hit]:
    import scimag

    for row in rows:
        doi = row.get("doi")
        if doi:
            if not isinstance(doi, str):
                raise ValueError("Expected a string DOI")
            row["aa_scihub"] = aa_dois.contains(doi)
            refs = scimag.lookup(doi)
            if refs:
                row["scimag"] = refs
                if len(refs) == 1:
                    row["scimag_match"] = bool(
                        row.get("md5") and row.get("md5") == refs[0]["md5"]
                    )
        digest = row.get("md5")
        if digest and not row.get("btih"):
            if not isinstance(digest, str):
                raise ValueError("Expected a string MD5")
            candidates = sources(book_search, digest)
            if candidates:
                choice = next(
                    (c for c in candidates if c["source_id"] == row["source_id"]),
                    candidates[0],
                )
                row.update(
                    name=choice["name"],
                    btih=choice["btih"],
                    download_id=choice["source_id"],
                )
    return rows
