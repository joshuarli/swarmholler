"""Compare paired prefixes of the pinned raw and projected metadata editions."""

from collections import Counter
from collections.abc import Iterator
from compression import zstd
from contextlib import closing
import gzip
import hashlib
from itertools import batched
import json
from pathlib import Path
import platform
import resource
import sqlite3
import struct
import tempfile

import duckdb

from display_blocks import BLOCK, read_block, write_block
from metadata import Coordinate, Core, core, projected_claims
from native_aa import MAX_RECORD_BYTES

SAMPLES = {
    "aarecords": ("6cffe1afad92a6b62dc667e8cab70d561b59090be5f5d89274992dd2845c0b12",
                  "ac0b63aab70bd72b036bc6fdabc9a7a0ca2d2dd890507425ef06f5c36190a83f"),
    "aarecords_journals": ("569587a2219b8ee6faa3ee958ad6b37cf13cee03d7b84d6d0ff9f261db1e9230",
                           "c8096e3b004d3e3e38b449295bfd649a8cbcd931dff2967423890330617ab20d"),
    "aarecords_metadata": ("06a109c6260f0067d6331f95a21f34e91bf70e9c7ea43478ab605a59799d8d5d",
                           "11114a90f58791ba350473fe293801b9079dc3aa97043b6adc319f57bb190fb2"),
}
COUNT = 10_000
LIMIT = 64 << 20
PREFIX = struct.Struct("<III")
PART_ROWS = {"aarecords": 1245184, "aarecords_journals": 3473408, "aarecords_metadata": 9732096}


def check(path: Path, digest: str) -> None:
    with path.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != digest:
            raise ValueError(f"Unexpected sample digest for {path.name}")


def paired(prefix: Path, parquet: Path, family: str, missing: Counter[str],
           differences: Counter[str]) -> Iterator[Core]:
    with (gzip.open(prefix) as stream,
          duckdb.connect(config={"threads": 1, "memory_limit": "256MB",
                                 "max_temp_directory_size": "0B"}) as source):
        source.execute("SET enable_progress_bar=false")
        counts = source.execute("""
            SELECT count(*), countif(collection IS DISTINCT FROM ?
                OR source_shard IS DISTINCT FROM 0 OR source_line IS DISTINCT FROM file_row_number+1
                OR id IS NULL OR id='')
            FROM read_parquet(?, file_row_number=true)
        """, [family, str(parquet)]).fetchone()
        if counts != (PART_ROWS[family], 0):
            raise ValueError(f"Inconsistent partition coordinates for {family}")
        cursor = source.execute("""
            SELECT collection, source_shard, source_line, id, title, author, year_raw,
                   publisher, edition, dois, isbn13s, isbn10s, issns, oclc_ids, pmids,
                   lccns, openlibrary_ids, md5s, catalog_ids
            FROM read_parquet(?) LIMIT ?
        """, [str(parquet), COUNT])
        columns = [entry[0] for entry in cursor.description]
        line = 0
        while batch := cursor.fetchmany(128):
            for values in batch:
                line += 1
                raw = stream.readline(MAX_RECORD_BYTES + 1)
                if not raw or len(raw) > MAX_RECORD_BYTES:
                    raise ValueError(f"Missing or oversized raw line {line}")
                row = core(json.loads(raw), Coordinate(family, 0, line))
                other = dict(zip(columns, values, strict=True))
                if values[:4] != (family, 0, line, row.record_id):
                    raise ValueError(f"Projection mismatch at {line}")
                claims = set(row.claims()) - set(projected_claims(other))
                omitted = [k for k, v in claims if v and (k, v) != ("aarecord_id", row.record_id)]
                missing.update(omitted)
                if omitted:
                    differences["identifier_set"] += 1
                for field, name in (("title", "title"), ("author", "author"), ("year", "year_raw"),
                                    ("publisher", "publisher"), ("edition_varia", "edition")):
                    if row.preferred(field) != (other[name] or ""):
                        differences[name] += 1
                yield row
        if line != COUNT:
            raise ValueError("Incomplete projection")


def claim_bytes(db: sqlite3.Connection) -> dict[str, int]:
    """Account for sorted, front-coded keys with one restart per 256 postings."""
    plain = packed = directory = 0
    cursor = db.execute("SELECT scheme,value,item FROM claims ORDER BY scheme,value,item")
    while rows := cursor.fetchmany(256):
        previous = b""
        payload = bytearray()
        for scheme, value, item in rows:
            key = json.dumps((scheme, value), ensure_ascii=False, separators=(",", ":")).encode()
            if not previous:
                directory += BLOCK.size + 4 + len(key)
            shared = 0
            for a, b in zip(previous, key, strict=False):
                if a != b:
                    break
                shared += 1
            payload.extend(PREFIX.pack(shared, len(key) - shared, item))
            payload.extend(key[shared:])
            previous = key
        frame = zstd.compress(bytes(payload), level=6)
        decoded = zstd.decompress(frame)
        pos = 0
        previous = b""
        for scheme, value, item in rows:
            shared, size, line = PREFIX.unpack_from(decoded, pos)
            pos += PREFIX.size
            previous = previous[:shared] + decoded[pos:pos + size]
            pos += size
            if line != item or json.loads(previous) != [scheme, value]:
                raise ValueError("Claim round trip failed")
        if pos != len(decoded):
            raise ValueError("Trailing claim bytes")
        plain += len(payload)
        packed += len(frame)
    return dict(directory=directory, front_coded=plain, zstd6=packed)


def measure(root: Path, family: str) -> dict[str, object]:
    prefix, parquet = root / (family + ".prefix"), root / (family + ".parquet")
    raw_digest, parquet_digest = SAMPLES[family]
    check(prefix, raw_digest)
    check(parquet, parquet_digest)
    missing: Counter[str] = Counter()
    differences: Counter[str] = Counter()
    schemes: Counter[str] = Counter()
    populated: Counter[str] = Counter()
    with tempfile.TemporaryDirectory(dir=root) as folder:
        stage = Path(folder)
        index = stage / "index.db"
        with (closing(sqlite3.connect(index)) as db, db,
              (stage / "display.offsets").open("x+b") as offsets,
              (stage / "display.blocks").open("x+b") as data):
            db.executescript("""
                PRAGMA journal_mode=OFF;
                PRAGMA max_page_count=32768;
                CREATE TABLE claims(scheme TEXT, value TEXT, item INTEGER,
                    PRIMARY KEY(scheme,value,item)) WITHOUT ROWID;
                CREATE VIRTUAL TABLE terms USING fts5(title,author,content='',
                    tokenize='unicode61 remove_diacritics 2',detail=column,columnsize=0);
            """)
            compressed = {size: 0 for size in (16, 32, 64, 128)}
            raw_bytes = 0
            block = 0
            for group in batched(paired(prefix, parquet, family, missing, differences), 128):
                encoded = []
                for row in group:
                    line = row.origin.line
                    keys = sorted(set(row.keys()))
                    schemes.update(k for k, _ in keys)
                    populated.update(k for k in ("title", "author", "year", "publisher", "edition_varia")
                                     if row.preferred(k))
                    db.executemany("INSERT INTO claims VALUES(?,?,?)", ((k, v, line) for k, v in keys))
                    db.execute("INSERT INTO terms(rowid,title,author) VALUES(?,?,?)",
                               (line, row.preferred("title"), row.preferred("author")))
                    encoded.append(json.dumps((row.record_id, row.display, row.search, row.identifiers),
                                              separators=(",", ":"), ensure_ascii=False).encode())
                for size in compressed:
                    for chunk in batched(encoded, size):
                        payload = b"\n".join(chunk)
                        frame = zstd.compress(payload, level=6)
                        if zstd.decompress(frame) != payload:
                            raise ValueError("Zstandard round trip failed")
                        compressed[size] += BLOCK.size + len(frame)
                        if size == 32:
                            raw_bytes += len(payload)
                            write_block(offsets, data, payload, LIMIT)
                            if read_block(offsets, data, block, LIMIT) != payload:
                                raise ValueError("Display round trip failed")
                            block += 1
            db.execute("INSERT INTO terms(terms) VALUES('integrity-check')")
            db.commit()
            components = dict(db.execute("SELECT name,sum(pgsize) FROM dbstat GROUP BY name"))
            claims = claim_bytes(db)
            if db.execute("SELECT count(*) FROM claims WHERE scheme='id'").fetchone() != (COUNT,):
                raise ValueError("Unindexed source records")
            if db.execute("SELECT count(*) FROM claims").fetchone() != (schemes.total(),):
                raise ValueError("Unindexed claims")
        sizes = {p.name: p.stat().st_size for p in stage.iterdir()}
        allocated = sum(p.stat().st_blocks * 512 for p in stage.iterdir())
        return dict(collection=family, source_shard=0, first_line=1, accepted=COUNT,
                    raw_prefix_bytes=prefix.stat().st_size, prefix_sha256=raw_digest,
                    parquet_sha256=parquet_digest, checked_part_coordinates=PART_ROWS[family],
                    missing_projected_claims=missing,
                    selected_differences=differences, populated=populated, exact_keys=schemes,
                    jsonl_bytes=raw_bytes, zstd6_display_bytes=compressed,
                    sqlite_components=components, claim_bytes=claims,
                    zlib3_32_files=sizes, allocated_bytes=allocated)


if __name__ == "__main__":
    samples = [measure(Path(".work/tmp"), family) for family in SAMPLES]
    print(json.dumps(dict(samples=samples, python=platform.python_version(), os=platform.platform(),
                          sqlite=sqlite3.sqlite_version, duckdb=duckdb.__version__,
                          peak_rss_native_units=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss),
                     indent=2, sort_keys=True))
