#!/usr/bin/env python3
"""Sequential, single-shard books ingestion with hard budgets and receipts.

Downloads exactly one selected torrent file via aa_sync.transfer, imports it
with native_aa.import_shard under a DB cap + free-space reserve, verifies the
published shard, writes a JSON receipt, then deletes the compressed input
only after verification. Never overlaps downloads/imports.
"""
import argparse
import hashlib
import json
import shutil
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import aa_sync
import native_aa

GIB = 1024**3
RESERVE = 20 * GIB          # user-mandated floor (10% gate waived explicitly)
MAX_DB = 8 * GIB            # hard cap for one shard DB; synthetic ~241 B/row


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("idx", type=int, help="torrent file index (e.g. 16)")
    ap.add_argument("--max-db-gib", type=float, default=8.0)
    ap.add_argument("--reserve-gib", type=float, default=20.0)
    ap.add_argument("--out", default="receipts")
    args = ap.parse_args()

    t0 = time.time()
    free = shutil.disk_usage(".").free
    print(f"free={free/GIB:.2f} GiB reserve={args.reserve_gib:.1f} GiB max_db={args.max_db_gib:.1f} GiB", flush=True)
    if free < args.reserve_gib * GIB + args.max_db_gib * GIB:
        print("REFUSED: free space below reserve + DB cap", flush=True)
        return 2

    listing = aa_sync.bootstrap()
    if args.idx not in listing:
        print(f"REFUSED: torrent index {args.idx} not in inventory", flush=True)
        return 2
    name, size = listing[args.idx]
    print(f"shard idx={args.idx} {name} {size/GIB:.3f} GiB", flush=True)
    if free < size + args.reserve_gib * GIB:
        print("REFUSED: free space below input + reserve", flush=True)
        return 2

    folder = Path("aa-index") / f"shard-{args.idx}"
    # headroom inside transfer = reserve only; import runs strictly after download.
    (path,) = aa_sync.transfer(folder, [args.idx], listing, int(args.reserve_gib * GIB))
    print(f"downloaded {path} {path.stat().st_size} bytes", flush=True)
    if path.stat().st_size != size:
        print("REFUSED: downloaded size mismatch", flush=True)
        return 3
    h = hashlib.sha256()
    with path.open("rb") as _f:
        for _chunk in iter(lambda: _f.read(1 << 20), b""):
            h.update(_chunk)
    digest = h.hexdigest()
    print(f"input sha256={digest}", flush=True)

    # native_aa.DB lives next to native_aa.py (repo root of worktree).
    native_aa.DB = Path(native_aa.__file__).resolve().parent / "native_aa.db"
    before = shutil.disk_usage(".").free
    count = native_aa.import_shard(
        path,
        expected_sha256=digest,
        max_db_bytes=int(args.max_db_gib * GIB),
        min_free_bytes=int(args.reserve_gib * GIB),
    )
    after = shutil.disk_usage(".").free
    print(f"imported {count} records; free {before/GIB:.2f} -> {after/GIB:.2f} GiB", flush=True)

    # Verify published shard: integrity + inventory row.
    dests = list(native_aa.databases())
    ok = False
    for d in dests:
        with sqlite3.connect(d.as_uri() + "?mode=ro", uri=True) as db:
            row = db.execute("SELECT name, sha256, records FROM shards WHERE name=?", (Path(name).name,)).fetchone()
            if row and row[1] == digest and row[2] == count:
                ok = True
                print(f"verified {d}: {row}", flush=True)
    if not ok:
        print("REFUSED: published shard did not verify; input retained", flush=True)
        return 4

    # Only now reclaim the campaign-owned compressed input.
    path.unlink()
    shutil.rmtree(folder, ignore_errors=True)

    receipt = {
        "idx": args.idx, "name": Path(name).name, "path": name,
        "compressed_bytes": size, "sha256": digest,
        "records": count, "elapsed_s": round(time.time() - t0, 2),
        "max_db_bytes": int(args.max_db_gib * GIB),
        "reserve_bytes": int(args.reserve_gib * GIB),
        "published": [str(p) for p in dests],
    }
    outdir = Path(args.out)
    outdir.mkdir(exist_ok=True)
    (outdir / f"shard-{args.idx}.json").write_text(json.dumps(receipt, indent=1) + "\n")
    print(json.dumps(receipt, indent=1), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
