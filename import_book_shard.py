#!/usr/bin/env python3
"""Import one already-downloaded book shard under hard budgets, with receipt.

Idempotent: if the shard is already published with the same digest, exits 0
without re-import. Otherwise imports via native_aa.import_shard (which itself
hashes the input while streaming it), verifies the published inventory row,
and only then deletes the compressed input. Safe to re-run after a kill:
the staging temp dir from a killed import is removed by this driver first.
"""
import argparse
import hashlib
import json
import shutil
import sqlite3
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import native_aa

GIB = 1024**3


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("path", type=Path)
    ap.add_argument("--max-db-gib", type=float, default=8.0)
    ap.add_argument("--reserve-gib", type=float, default=20.0)
    ap.add_argument("--out", default="receipts")
    args = ap.parse_args()

    t0 = time.time()
    path = args.path
    if not path.is_file():
        print(f"REFUSED: input missing {path}", flush=True)
        return 2
    size = path.stat().st_size
    digest = sha256_file(path)
    print(f"input {path} {size} bytes sha256={digest}", flush=True)

    free = shutil.disk_usage(".").free
    print(f"free={free/GIB:.2f} GiB reserve={args.reserve_gib:.1f} GiB max_db={args.max_db_gib:.1f} GiB", flush=True)
    if free < args.reserve_gib * GIB + args.max_db_gib * GIB:
        print("REFUSED: free space below reserve + DB cap", flush=True)
        return 2

    native_aa.DB = Path(native_aa.__file__).resolve().parent / "native_aa.db"
    # Already published with this digest? No-op: never re-import.
    try:
        if native_aa.published_digest(path.name, digest):
            print(f"already published: {path.name} {digest}", flush=True)
            return 0
    except ValueError as exc:
        print(f"REFUSED: {exc}", flush=True)
        return 2
    # Reclaim orphaned staging from a previously killed import (same repo,
    # prefix owned by native_aa.build_shard). Published DBs are never touched.
    for stale in Path(".").glob(".native_aa.db.build-*"):
        print(f"removing orphaned staging {stale}", flush=True)
        shutil.rmtree(stale, ignore_errors=True)

    before = shutil.disk_usage(".").free
    count = native_aa.import_shard(
        path,
        expected_sha256=digest,
        max_db_bytes=int(args.max_db_gib * GIB),
        min_free_bytes=int(args.reserve_gib * GIB),
    )
    after = shutil.disk_usage(".").free
    print(f"imported {count} records; free {before/GIB:.2f} -> {after/GIB:.2f} GiB", flush=True)

    dests = list(native_aa.databases())
    ok = False
    for d in dests:
        with sqlite3.connect(d.as_uri() + "?mode=ro", uri=True) as db:
            row = db.execute("SELECT name, sha256, records FROM shards WHERE name=?", (path.name,)).fetchone()
            if row and row[1] == digest and row[2] == count:
                ok = True
                print(f"verified {d}: {row}", flush=True)
    if not ok:
        print("REFUSED: published shard did not verify; input retained", flush=True)
        return 4

    # Only after verification reclaim the campaign-owned compressed input.
    path.unlink()
    shutil.rmtree(path.parent.parent.parent, ignore_errors=True)

    receipt = {
        "name": path.name, "path": str(path), "compressed_bytes": size,
        "sha256": digest, "records": count,
        "elapsed_s": round(time.time() - t0, 2),
        "max_db_bytes": int(args.max_db_gib * GIB),
        "reserve_bytes": int(args.reserve_gib * GIB),
        "published": [str(p) for p in dests],
    }
    outdir = Path(args.out)
    outdir.mkdir(exist_ok=True)
    (outdir / f"{path.name}.json").write_text(json.dumps(receipt, indent=1) + "\n")
    print(json.dumps(receipt, indent=1), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
