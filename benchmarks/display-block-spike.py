"""Estimate an indexed compressed display payload, not a replacement backend."""
import argparse
from contextlib import closing
import json
from pathlib import Path
import random
import sqlite3
import struct
import tempfile
import time
import zlib

import bench_native as bench
import native_aa
from catalog_types import object_fields

COLUMNS = "title,author,year,lang,format,content_type,filesize,paths,doi,scimag_id"


def sample_layout(connection: sqlite3.Connection, folder: Path, rows_per_block: int) -> dict[str, int]:
    index = []
    sql = "SELECT rowid," + COLUMNS + " FROM items ORDER BY rowid"
    filename = folder / "blocks.bin"
    uncompressed = 0
    row_count = 0
    with filename.open("wb") as sink:
        cursor = connection.execute(sql)
        while records := cursor.fetchmany(rows_per_block):
            if any(row[0] != row_count+i+1 for i, row in enumerate(records)):
                raise ValueError("spike assumes contiguous SQLite rowids")
            row_count += len(records)
            payload = json.dumps([row[1:] for row in records], ensure_ascii=False,
                                 separators=(",", ":")).encode("utf-8")
            uncompressed += len(payload)
            compressed = zlib.compress(payload, 3)
            index.append((sink.tell(), len(compressed)))
            sink.write(compressed)
    index_file = folder / "index.bin"
    with index_file.open("wb") as sink:
        for record in index:
            sink.write(struct.pack("<QI", *record))
    ids = random.Random(114).sample(range(1, row_count+1), min(512, row_count))
    block_ns, sqlite_ns = [], []
    check_sql = "SELECT " + COLUMNS + " FROM items WHERE rowid=?"
    # Cached reads, alternating which receiver runs first per id.
    with filename.open("rb") as data, index_file.open("rb") as table:
        for i, rid in enumerate(ids):
            block, local = divmod(rid-1, rows_per_block)
            def compressed_read(block: int = block, local: int = local) -> object:
                table.seek(12*block)
                offset, length = struct.unpack("<QI", table.read(12))
                data.seek(offset)
                return json.loads(zlib.decompress(data.read(length)))[local]

            def sqlite_read(rid: int = rid) -> list[object]:
                return list(connection.execute(check_sql, (rid,)).fetchone())

            timings = [(compressed_read, block_ns), (sqlite_read, sqlite_ns)]
            if i % 2:
                timings.reverse()
            results = []
            for read, recorded in timings:
                start = time.perf_counter_ns()
                results.append(read())
                recorded.append(time.perf_counter_ns()-start)
            if results[0] != results[1]:
                raise ValueError(f"display row {rid} failed exact reconstruction")
    def p95(samples: list[int]) -> int:
        return sorted(samples)[(len(samples)*95+99)//100-1]
    return dict(
        rows_per_block=rows_per_block, compared_rows=len(ids), blocks=len(index),
        original_json_bytes=uncompressed,
        compressed_payload_bytes=filename.stat().st_size, offset_table_bytes=index_file.stat().st_size,
        allocated_bytes=sum(f.stat().st_blocks*512 for f in (filename,index_file)),
        random_display_p95_ns=p95(block_ns), sqlite_display_p95_ns=p95(sqlite_ns),
    )


def run(args: argparse.Namespace) -> dict[str, object]:
    with tempfile.TemporaryDirectory(dir=args.workspace, prefix="swarm-blocks-") as directory:
        root = Path(directory)
        native_aa.DB = root / "native_aa.db"
        fixture = root / "aarecords__0.json.gz"
        generated = bench.write_fixture(fixture, args.rows)
        accepted = native_aa.import_shard(fixture, max_db_bytes=args.max_db_bytes)
        stats = bench.database_stats(native_aa.DB)
        if not stats["dbstat_bytes"]:
            raise ValueError("SQLite dbstat is required to allocate baseline components")
        items = object_fields(stats["dbstat_bytes"])["items"]
        allocated = stats["allocated_bytes"]
        if not isinstance(items, int) or not isinstance(allocated, int):
            raise ValueError("SQLite allocation counts are not integers")
        variants = []
        with closing(sqlite3.connect(native_aa.DB.as_uri() + "?mode=ro", uri=True)) as db:
            for size in (32, 64, 128, 256, 1024):
                result = sample_layout(db, root, size)
                result["illustrative_bytes_replacing_only_items"] = (
                    allocated - items + result["allocated_bytes"]
                )
                variants.append(result)
        return dict(
            schema=1, fixture=generated, accepted_rows=accepted, items_page_bytes=items,
            installed_allocated_bytes=allocated, variants=variants,
            scope="Synthetic storage-only prototype. Retains baseline index/identifier bytes by accounting; no replacement search implementation, schema, ABI, mutation support, or promotion.",
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rows", type=int, default=250_000)
    parser.add_argument("--max-db-bytes", type=int, default=2**28)
    args = parser.parse_args()
    if not 5 <= args.rows <= 250_000 or args.output.exists():
        parser.error("this spike permits 5 to 250,000 rows and a new output")
    result = run(args)
    with args.output.open("x") as stream:
        json.dump(result, stream, indent=2, sort_keys=True)
        stream.write("\n")
