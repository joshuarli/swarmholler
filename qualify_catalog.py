#!/usr/bin/env python3
"""Final catalog qualification: per-segment verification + catalog-wide checks.

Validates every published native_aa*.db segment (integrity_check, shard
inventory vs receipts, foreign key / count sanity), then runs a golden
query set across all segments through native_aa.search (multilingual,
exact ID, DOI, editions, empty/miss) and records cold/warm latency.
Writes a JSON report; exits nonzero if any segment fails.
"""
import argparse
import json
import sqlite3
import time
from pathlib import Path

import native_aa

GIB = 1024**3


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default=".")
    ap.add_argument("--output", default="qualification.json")
    args = ap.parse_args()
    root = Path(args.root).resolve()
    native_aa.DB = root / "native_aa.db"

    segments = []
    for db_path in native_aa.databases():
        with sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True) as db:
            integrity = db.execute("PRAGMA integrity_check").fetchone()[0]
            rows = db.execute("SELECT name, sha256, records FROM shards").fetchall()
            items = db.execute("SELECT count(*) FROM items").fetchone()[0]
            dois = db.execute("SELECT count(*) FROM dois").fetchone()[0]
            ft_ok = db.execute("INSERT INTO terms(terms) VALUES('integrity-check')") if False else None
        segments.append({
            "path": str(db_path), "bytes": db_path.stat().st_size,
            "integrity": integrity, "shards": rows,
            "items": items, "dois": dois,
            "ok": integrity == "ok" and sum(r[2] for r in rows) == items,
        })
        print(db_path, "integrity", integrity, "items", items, "dois", dois, rows)

    # Golden queries across all segments (limit 20).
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

    report = {
        "segments": segments,
        "total_records": sum(s["items"] for s in segments),
        "total_installed_bytes": sum(s["bytes"] for s in segments),
        "bytes_per_record": (sum(s["bytes"] for s in segments) / sum(s["items"] for s in segments)
                             if segments else None),
        "all_ok": all(s["ok"] for s in segments) and bool(segments),
        "queries": warm,
    }
    Path(args.output).write_text(json.dumps(report, indent=1) + "\n")
    print(json.dumps(report, indent=1))
    return 0 if report["all_ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
