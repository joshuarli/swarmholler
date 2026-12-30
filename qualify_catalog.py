#!/usr/bin/env python3
"""Verify SQLite segments and optionally require complete pinned collections."""
import argparse
import json
import os
import signal
import sqlite3
import sys
import tempfile
import time
from contextlib import closing
from pathlib import Path

import native_aa
from inventory import metadata_coverage
from metadata import FAMILIES


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__ + " Ctrl-C interrupts verification (130).",
        epilog="Example: python3 qualify_catalog.py --root . --require aarecords")
    ap.add_argument("--root", default=".", help="Directory with native segments (default current directory)")
    ap.add_argument("--output", default="qualification.json", help="Report path (default qualification.json)")
    ap.add_argument("--require", action="append", default=[],
                    choices=FAMILIES, help="Require every pinned shard of this family (repeatable, default none)")
    args = ap.parse_args()
    root = Path(args.root).resolve()
    native_aa.DB = root / "native_aa.db"
    output = Path(args.output)
    paths = list(native_aa.databases())
    if output.exists() and any(output.samefile(path) for path in paths):
        ap.error("report would overwrite a catalog segment")

    segments = []
    total_records = total_bytes = 0
    declarations: list[tuple[str, str, int]] = []
    for db_path in paths:
        with closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True)) as db:
            integrity = db.execute("PRAGMA integrity_check").fetchone()[0]
            rows = db.execute("SELECT name, sha256, records FROM shards").fetchall()
            items = db.execute("SELECT count(*) FROM items").fetchone()[0]
            dois = db.execute("SELECT count(*) FROM dois").fetchone()[0]
            declarations.extend(rows)
            sample = db.execute("SELECT rid FROM items LIMIT 1").fetchone()
            if sample is None:
                raise ValueError(f"Empty catalog segment {db_path.name}")
            rid = sample[0]
            key = "md5:" + rid.hex() if isinstance(rid, bytes) else rid
            hits = native_aa._query(db_path, key, "", "", 0, 1)
            exact = bool(hits and hits[0]["record_id"] == key)
        total_records += items
        total_bytes += db_path.stat().st_size
        segments.append({
            "path": db_path.name, "bytes": db_path.stat().st_size,
            "allocated_bytes": db_path.stat().st_blocks * 512, "exact_sample": exact,
            "integrity": integrity, "shards": rows,
            "items": items, "dois": dois,
            "ok": integrity == "ok" and sum(r[2] for r in rows) == items and exact,
        })
        print(db_path, "integrity", integrity, "items", items, "dois", dois, rows)

    queries = [
        ("miss", "nonexistent-bibliographic-needle", "", ""),
        ("unicode", "", "雪 解氷", ""),
        ("diacritics", "ecologie rivage", "", ""),
        ("exact-id-shape", "md5:28318da8fa102ffc009d01a4218ccd41", "", ""),
    ]
    warm = []
    for name, q, title, author in queries:
        t0 = time.perf_counter()
        hits = native_aa.search(q, title=title, author=author, limit=20)
        warm.append({"query": name, "count": len(hits), "elapsed_ms": round((time.perf_counter() - t0) * 1000, 3)})
        print(name, len(hits), warm[-1]["elapsed_ms"], "ms")

    coverage = metadata_coverage(declarations)
    required_ok = all(coverage["matched_rows"][k] == coverage["expected_rows"][k]
                      for k in args.require)
    report = {
        "coverage": coverage, "required": args.require,
        "segments": segments,
        "total_records": total_records,
        "total_installed_bytes": total_bytes,
        "bytes_per_record": total_bytes / total_records if total_records else None,
        "all_ok": required_ok and all(s["ok"] for s in segments) and bool(segments),
        "queries": warm,
    }
    rendered = json.dumps(report, indent=1)
    with tempfile.TemporaryDirectory(dir=output.parent) as folder:
        staged = Path(folder) / "report.json"
        with staged.open("x", encoding="utf-8") as stream:
            stream.write(rendered + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        staged.replace(output)
        directory = os.open(output.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    print(rendered)
    return 0 if report["all_ok"] else 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KeyboardInterrupt:
        print("Verification interrupted. Re-run to check the catalog.", file=sys.stderr)
        signal.signal(signal.SIGINT, signal.SIG_DFL)
        signal.raise_signal(signal.SIGINT)
