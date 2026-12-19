"""Compact exact DOI membership for Anna's Archive's scihub_dois snapshot."""

import argparse
import gzip
import json
import os
import re
import sqlite3
import tempfile
import zlib
from contextlib import closing
from pathlib import Path

from catalog_types import json_object

ROOT = Path(__file__).resolve().parent / "aa-index"
SOURCE = (
    ROOT
    / "native/aa_derived_mirror_metadata_20260208/mariadb/allthethings.scihub_dois.00000.dat.gz"
)
DB = ROOT / "scihub-dois.db"
ESCAPES = {
    b"0": b"\0",
    b"n": b"\n",
    b"r": b"\r",
    b"b": b"\b",
    b"Z": b"\x1a",
    b"t": b"\t",
}
ESCAPED = re.compile(rb"\\(.)")
PREFIX = re.compile(rb"^(?:doi:\s*|https?://(?:dx\.)?doi\.org/)")


def normalize(raw: bytes) -> bytes:
    return PREFIX.sub(b"", raw.strip(b"\x00 \t\r\n").lower()).strip()


def unescape(raw: bytes) -> bytes:
    return ESCAPED.sub(lambda m: ESCAPES.get(m[1], m[1]), raw)


def build(source: Path = SOURCE) -> dict[str, object]:
    if DB.exists():
        raise FileExistsError(DB)
    DB.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=DB.parent) as tmp:
        staging = Path(tmp) / "staging.db"
        with closing(sqlite3.connect(staging)) as db, gzip.open(source, "rb") as stream:
            db.executescript("""
            pragma journal_mode=off;
            pragma synchronous=off;
            create table blocks(lo blob,hi blob,data blob);
            create table info(stats text);
            """)
            if stream.readline().rstrip() != b'"doi"':
                raise ValueError("Unexpected DOI header")
            batch: list[bytes] = []
            scanned = skipped = escaped = 0

            def flush() -> None:
                batch.sort()
                for i in range(0, len(batch), 4096):
                    block = batch[i : i + 4096]
                    db.execute(
                        "insert into blocks values(?,?,?)",
                        (block[0], block[-1], zlib.compress(b"\n".join(block), 1)),
                    )
                batch.clear()

            for row in stream:
                scanned += 1
                if not row.startswith(b'"') or not row.endswith(b'"\n'):
                    raise ValueError(f"Unexpected line {scanned + 1}: {row[:60]!r}")
                raw = row[1:-2]
                if b"\\" in raw:
                    escaped += 1
                    raw = unescape(raw)
                value = raw.lower() if raw.startswith(b"10.") else normalize(raw)
                value = value.strip(b"\x00 \t\r\n")
                if not value.startswith(b"10.") or b"/" not in value or b"\n" in value:
                    skipped += 1
                    continue
                batch.append(value)
                if len(batch) == 262144:
                    flush()
                    if scanned % 16777216 < 262144:
                        print(scanned, flush=True)
            flush()
            if not scanned or scanned == skipped:
                raise ValueError("No DOI records read")
            stats = {
                "source": source.name,
                "rows": scanned,
                "indexed": scanned - skipped,
                "skipped": skipped,
                "escaped": escaped,
            }
            db.execute("insert into info values(?)", (json.dumps(stats),))
            db.execute("create index bounds on blocks(lo,hi)")
            db.commit()
        os.link(staging, DB)
    return status()


def _connect() -> sqlite3.Connection:
    return sqlite3.connect(DB.as_uri() + "?mode=ro&immutable=1", uri=True)


def status() -> dict[str, object]:
    if not DB.is_file():
        return {"available": False}
    with closing(_connect()) as db:
        return {
            "available": True,
            "bytes": DB.stat().st_size,
            **json_object(db.execute("select stats from info").fetchone()[0]),
        }


def contains(doi: str) -> bool | None:
    if not DB.is_file():
        return None
    value = normalize(doi.encode())
    if not value.startswith(b"10.") or b"/" not in value or b"\n" in value:
        return False
    with closing(_connect()) as db:
        rows = db.execute(
            "select data from blocks indexed by bounds where lo<=? and hi>=?",
            (value, value),
        )
        return any(value in zlib.decompress(data).split(b"\n") for (data,) in rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["build", "status", "contains"])
    parser.add_argument("doi", nargs="?")
    parser.add_argument("--source", type=Path, default=SOURCE)
    args = parser.parse_args()
    if args.action == "contains" and not args.doi:
        parser.error("Provide a DOI")
    print(
        json.dumps(
            build(args.source)
            if args.action == "build"
            else status()
            if args.action == "status"
            else contains(args.doi)
        )
    )
