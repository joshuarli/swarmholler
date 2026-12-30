"""Install and query the bounded February 2026 bibliographic slice offline."""

from collections.abc import Iterator
import argparse
from contextlib import closing
from dataclasses import dataclass
import gzip
import hashlib
import json
from pathlib import Path
import re
import shutil
import sqlite3
import zlib

from catalog_query import match_expression
from catalog_types import object_fields
from metadata import (Coordinate, Core, FAMILIES, PREFIX_ROWS, PREFIX_SHA256,
                      core, snapshot, strings, unpack_display)
from native_aa import MAX_RECORD_BYTES, opened_source, publish_database, verify_unchanged
from scry_lookup import parse_doi

ROOT = Path(__file__).resolve().parent
BLOCK_ROWS = 32
BLOCK_LIMIT = 8 << 20
SEGMENT_LIMIT = 64 << 20
RESERVE = 20 << 30
SCHEMA = """
PRAGMA user_version=1;
CREATE TABLE receipt(family TEXT PRIMARY KEY, prefix_sha256 TEXT NOT NULL, display_sha256 TEXT NOT NULL,
    accepted INTEGER NOT NULL CHECK(accepted>0)) WITHOUT ROWID;
CREATE TABLE blocks(number INTEGER PRIMARY KEY, payload BLOB NOT NULL);
CREATE TABLE claims(scheme TEXT, value TEXT, item INTEGER,
    PRIMARY KEY(scheme,value,item)) WITHOUT ROWID;
CREATE VIRTUAL TABLE terms USING fts5(title,author,content='',
    tokenize='unicode61 remove_diacritics 2',detail=column,columnsize=0);
"""


def segment(family: str) -> Path:
    if family not in FAMILIES:
        raise ValueError("Unknown collection")
    return ROOT / f"metadata_core.{family}.db"


def installed() -> list[str]:
    return [family for family in FAMILIES if segment(family).is_file()]


@dataclass(frozen=True)
class Prefix:
    family: str
    shard: int
    sha256: str
    rows: int = PREFIX_ROWS

    def __post_init__(self) -> None:
        if (self.family not in FAMILIES or type(self.shard) is not int
                or not 0 <= self.shard < 12
                or not re.fullmatch(r"[0-9a-f]{64}", self.sha256)
                or type(self.rows) is not int or self.rows < 1):
            raise ValueError("Invalid metadata prefix")

    @property
    def key(self) -> str:
        """Keep the original shard-zero receipt readable."""
        return self.family if self.shard == 0 else f"{self.family}__{self.shard}"

    def origin(self, line: int) -> Coordinate:
        return Coordinate(self.family, self.shard, line)


def pinned(family: str) -> Prefix:
    return Prefix(family, 0, PREFIX_SHA256[family], PREFIX_ROWS)


def receipt(db: sqlite3.Connection, prefix: Prefix) -> str:
    rows = db.execute("SELECT family,prefix_sha256,accepted,display_sha256 FROM receipt LIMIT 2").fetchall()
    if (db.execute("PRAGMA user_version").fetchone() != (1,) or len(rows) != 1 or
            rows[0][:3] != (prefix.key, prefix.sha256, prefix.rows)):
        raise ValueError(f"Unexpected metadata segment for {prefix.family}")
    return str(rows[0][3])


def records(path: Path, prefix: Prefix) -> Iterator[Core]:
    with opened_source(path) as (source, digest, before):
        if digest != prefix.sha256:
            raise ValueError(f"Wrong metadata prefix for {prefix.family}")
        with gzip.GzipFile(fileobj=source) as stream:
            for line in range(1, prefix.rows + 1):
                raw = stream.readline(MAX_RECORD_BYTES + 1)
                if len(raw) > MAX_RECORD_BYTES or not raw.endswith(b"\n"):
                    raise ValueError(f"Missing or oversized {prefix.family} line {line}")
                yield core(json.loads(raw), prefix.origin(line))
        verify_unchanged(source, before)


def block(db: sqlite3.Connection, number: int, rows: int = PREFIX_ROWS) -> list[bytes]:
    entry = db.execute("SELECT payload FROM blocks WHERE number=? AND length(payload)<=?",
                       (number, BLOCK_LIMIT * 2)).fetchone()
    if entry is None:
        raise ValueError("Missing or oversized metadata block")
    result = unpack_display(entry[0], BLOCK_LIMIT).split(b"\n")
    if len(result) != min(BLOCK_ROWS, rows - number * BLOCK_ROWS):
        raise ValueError("Incorrect metadata block length")
    return result


def decode(origin: Coordinate, encoded: bytes) -> Core:
    rid, display, search_fields, ids = json.loads(encoded.decode("utf-8"))
    if not isinstance(rid, str) or not rid:
        raise ValueError("Missing source identity")
    return Core(origin, rid, object_fields(display),
                object_fields(search_fields), object_fields(ids))


def verify(db: sqlite3.Connection, prefix: Prefix) -> None:
    expected = receipt(db, prefix)
    family = prefix.family
    digest = hashlib.sha256()
    if db.execute("PRAGMA integrity_check").fetchone() != ("ok",):
        raise ValueError("Metadata segment integrity failure")
    db.execute("""CREATE VIRTUAL TABLE temp.reference USING fts5(
        title,author,tokenize='unicode61 remove_diacritics 2',detail=column)""")
    db.execute("CREATE VIRTUAL TABLE temp.expected USING fts5vocab(temp,reference,instance)")
    db.execute("CREATE VIRTUAL TABLE temp.actual USING fts5vocab(main,terms,instance)")
    claims = 0
    for number in range((prefix.rows + BLOCK_ROWS - 1) // BLOCK_ROWS):
        for line, encoded in enumerate(block(db, number, prefix.rows), number * BLOCK_ROWS + 1):
            digest.update(encoded + b"\n")
            row = decode(prefix.origin(line), encoded)
            db.execute("INSERT INTO reference(rowid,title,author) VALUES(?,?,?)",
                       (line, row.preferred("title"), row.preferred("author")))
            for scheme, value in set(row.keys()):
                if not db.execute("SELECT 1 FROM claims WHERE scheme=? AND value=? AND item=?",
                                  (scheme, value, line)).fetchone():
                    raise ValueError(f"Missing claim at {family} line {line}")
                claims += 1
    if digest.hexdigest() != expected:
        raise ValueError("Metadata display checksum mismatch")
    if db.execute("SELECT count(*) FROM claims").fetchone() != (claims,):
        raise ValueError("Unexpected metadata claims")
    for a, b in (("expected", "actual"), ("actual", "expected")):
        if db.execute(f"SELECT * FROM {a} EXCEPT SELECT * FROM {b} LIMIT 1").fetchone():
            raise ValueError(f"FTS mismatch in {family}")


def install(path: Path, family: str) -> int:
    return install_prefix(path, pinned(family), segment(family))


def install_prefix(path: Path, prefix: Prefix, dest: Path) -> int:
    if dest.exists():
        with closing(sqlite3.connect(dest.as_uri() + "?mode=ro", uri=True)) as db:
            verify(db, prefix)
        return 0

    def build(db: sqlite3.Connection) -> int:
        db.executescript(SCHEMA)
        digest = hashlib.sha256()
        pending: list[bytes] = []
        for row in records(path, prefix):
            line = row.origin.line
            db.executemany("INSERT INTO claims VALUES(?,?,?)",
                           ((k, v, line) for k, v in sorted(set(row.keys()))))
            db.execute("INSERT INTO terms(rowid,title,author) VALUES(?,?,?)",
                       (line, row.preferred("title"), row.preferred("author")))
            pending.append(json.dumps((row.record_id, row.display, row.search, row.identifiers),
                                      ensure_ascii=False, separators=(",", ":")).encode())
            digest.update(pending[-1] + b"\n")
            if sum(map(len, pending)) + len(pending) - 1 > BLOCK_LIMIT:
                raise ValueError("Metadata block exceeds decode limit")
            if len(pending) == BLOCK_ROWS or line == prefix.rows:
                db.execute("INSERT INTO blocks VALUES(?,?)",
                           ((line - 1) // BLOCK_ROWS, zlib.compress(b"\n".join(pending), 3)))
                pending.clear()
        db.execute("INSERT INTO terms(terms) VALUES('integrity-check')")
        db.execute("INSERT INTO receipt VALUES(?,?,?,?)",
                   (prefix.key, prefix.sha256, digest.hexdigest(), prefix.rows))
        verify(db, prefix)
        return prefix.rows

    return publish_database(dest, SEGMENT_LIMIT, RESERVE, build)


def budget() -> dict[str, object]:
    manifest = snapshot()
    parts = {}
    remaining = 0
    for family in installed():
        path = segment(family)
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            receipt(db, pinned(family))
        stat = path.stat()
        allocated = stat.st_blocks * 512
        expected = sum(p["rows"] for p in manifest["partitions"] if p["collection"] == family)
        projected = ((expected - PREFIX_ROWS) * max(allocated, stat.st_size) + PREFIX_ROWS - 1) // PREFIX_ROWS
        remaining += projected
        parts[family] = dict(source_shard=0, first_line=1, last_line=PREFIX_ROWS,
                             prefix_sha256=PREFIX_SHA256[family], decoded=PREFIX_ROWS,
                             accepted=PREFIX_ROWS, aliases=0, quarantined=0, rejected=0,
                             expected=expected, bytes=stat.st_size,
                             allocated=allocated, projected_remaining=projected)
    complete = len(parts) == len(FAMILIES)
    free = shutil.disk_usage(ROOT).free
    return dict(snapshot=manifest["snapshot"], profile="core-prefix-v1", families=parts,
                coverage="partial" if parts else "uninstalled",
                free=free, reserve=RESERVE, staging=SEGMENT_LIMIT,
                projected_remaining=remaining if complete else None,
                crawl_fits=complete and remaining + SEGMENT_LIMIT + RESERVE <= free)


def query_parts(q: str) -> tuple[str, tuple[str, str, str] | None]:
    term = q.strip()
    if doi := parse_doi(term):
        term = "doi:" + doi
    if re.fullmatch(r"[0-9a-fA-F]{32}", term):
        term = "md5:" + term.lower()
    scheme, sep, value = term.partition(":")
    if sep and scheme and value:
        return "", (term, "claim:" + scheme, value)
    return term, None


def matches(db: sqlite3.Connection, q: str, title: str, author: str, limit: int,
            rows: int = PREFIX_ROWS) -> Iterator[int]:
    term, exact = query_parts(q)
    sql = ""
    params: list[str | int] = []
    if exact:
        sql = """SELECT item FROM claims WHERE scheme='id' AND value=?
                 UNION SELECT item FROM claims WHERE scheme=? AND value=?"""
        params.extend(exact)
    expression = match_expression(term, title, author)
    if expression:
        if sql:
            sql += " INTERSECT "
        sql += "SELECT rowid FROM terms WHERE terms MATCH ?"
        params.append(expression)
    if sql:
        for (line,) in db.execute(sql + " ORDER BY 1 LIMIT ?", [*params, limit]):
            if not isinstance(line, int) or not 1 <= line <= rows:
                raise ValueError("Invalid metadata posting")
            yield line


def search(q: str = "", title: str = "", author: str = "", offset: int = 0,
           limit: int = 40) -> list[dict[str, object]]:
    return search_segments([(segment(f), pinned(f)) for f in installed()], q, title, author, offset, limit)


def search_segments(segments: list[tuple[Path, Prefix]], q: str, title: str, author: str,
                    offset: int, limit: int) -> list[dict[str, object]]:
    if offset < 0 or limit < 0:
        raise ValueError("Expected nonnegative pagination")
    results: list[dict[str, object]] = []
    for path, prefix in segments:
        if len(results) == limit:
            break
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            receipt(db, prefix)
            number = -1
            rows: list[bytes] = []
            for line in matches(db, q, title, author, limit + offset - len(results), prefix.rows):
                if offset:
                    offset -= 1
                    continue
                index, local = divmod(line - 1, BLOCK_ROWS)
                if index != number:
                    rows = block(db, index, prefix.rows)
                    number = index
                row = decode(prefix.origin(line), rows[local])
                results.append(hit(row))
    return results


def hit(row: Core) -> dict[str, object]:
    origin = row.origin
    languages = row.display.get("most_likely_language_codes") or row.display.get("language_codes")
    return dict(source_id=f"core:2026-02-08:{origin.collection}:{origin.shard}:{origin.line}",
                record_id=row.record_id, collection=origin.collection, source_shard=origin.shard,
                source_line=origin.line, snapshot="2026-02-08", title=row.preferred("title"),
                author=row.preferred("author"), year=row.preferred("year"),
                edition=row.preferred("edition_varia"), publisher=row.preferred("publisher"),
                content_type=row.preferred("content_type"), lang=",".join(strings(languages)),
                display=row.display, search_fields=row.search, identifiers=row.identifiers)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, epilog=(
        "Run python3 metadata_core.py install to publish the three pinned prefixes. "
        "Run python3 metadata_core.py check-space before further acquisition. "
        "Exit 1 means missing coverage or insufficient projected space. "
        "Ctrl-C stops the build and keeps published segments."))
    parser.add_argument("action", nargs="?", choices=("install", "check-space"),
                        help="Build the slice or check remaining storage without importing")
    parser.add_argument("--inputs", type=Path, default=ROOT / ".work" / "tmp",
                        help="Directory containing COLLECTION.prefix files (default .work/tmp)")
    args = parser.parse_args()
    if args.action is None:
        parser.print_help()
        return 0
    if args.action == "install":
        for name in FAMILIES:
            install(args.inputs / (name + ".prefix"), name)
    report = budget()
    print(json.dumps(report, indent=2))
    return int(args.action == "check-space" and not report["crawl_fits"])


if __name__ == "__main__":
    raise SystemExit(main())
