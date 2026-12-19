"""Synthetic, end-to-end compact-display experiment; never a product backend."""
import argparse
from collections import defaultdict
from contextlib import closing
from hashlib import sha256
from itertools import islice
import json
from pathlib import Path
import platform
import re
import resource
import shutil
import sqlite3
import statistics
import struct
import sys
import tempfile
import time
import zlib

import bench_native as bench
import native_aa
from catalog_query import match_expression

DISPLAY_COLUMNS = (
    "title", "author", "year", "lang", "format", "content_type", "filesize",
    "paths", "doi", "scimag_id",
)
DISPLAY_SQL = ",".join(DISPLAY_COLUMNS)
BLOCK = struct.Struct("<QI")
SHADOW_SCHEMA = """
CREATE TABLE items(rid BLOB UNIQUE NOT NULL);
CREATE TABLE dois(doi TEXT COLLATE NOCASE, item INTEGER, PRIMARY KEY(doi,item)) WITHOUT ROWID;
CREATE TABLE releases(path TEXT UNIQUE NOT NULL);
CREATE VIRTUAL TABLE terms USING fts5(title,author,content='',
 tokenize='unicode61 remove_diacritics 2',detail=column,columnsize=0);
"""


def readonly(path):
    return sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)


def build_shadow(oracle, path, max_bytes):
    start = time.perf_counter_ns()
    with closing(readonly(oracle)) as src, closing(sqlite3.connect(path)) as db, db:
        db.executescript("PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;")
        page_size = db.execute("PRAGMA page_size").fetchone()[0]
        cap = max_bytes // page_size
        effective = db.execute(f"PRAGMA max_page_count={cap}").fetchone()[0]
        if not cap or effective > cap:
            raise ValueError("could not configure SQLite page cap")
        db.executescript(SHADOW_SCHEMA)
        items = src.execute("SELECT rowid,rid,title,author FROM items ORDER BY rowid")
        while records := items.fetchmany(1024):
            db.executemany("INSERT INTO items(rowid,rid) VALUES(?,?)",
                           ((rowid, rid) for rowid, rid, _, _ in records))
            db.executemany("INSERT INTO terms(rowid,title,author) VALUES(?,?,?)",
                           ((rowid, title, author) for rowid, _, title, author in records))
        db.executemany("INSERT INTO dois VALUES(?,?)",
                       src.execute("SELECT doi,item FROM dois ORDER BY doi,item"))
        db.executemany("INSERT INTO releases(rowid,path) VALUES(?,?)",
                       src.execute("SELECT rowid,path FROM releases ORDER BY rowid"))
        db.execute("INSERT INTO terms(terms) VALUES('integrity-check')")
    return time.perf_counter_ns()-start


def build_display(oracle, root, rows_per_block, mode):
    start = time.perf_counter_ns()
    offset_file, blocks_file = root / "display.offsets", root / "display.blocks"
    with (closing(readonly(oracle)) as db, offset_file.open("xb") as table,
          blocks_file.open("xb") as output):
        cursor = db.execute("SELECT rowid," + DISPLAY_SQL + " FROM items ORDER BY rowid")
        position = 1
        while records := cursor.fetchmany(rows_per_block):
            if any(row[0] != position+i for i, row in enumerate(records)):
                raise ValueError("experimental display layout assumes contiguous rowids")
            position += len(records)
            rows = [r[1:] for r in records]
            if mode == "array":
                payload = json.dumps(rows, ensure_ascii=False, separators=(",", ":")).encode()
            else:
                payload = b"\n".join(json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode() for row in rows)
            packed = zlib.compress(payload, 3)
            table.write(BLOCK.pack(output.tell(), len(packed)))
            output.write(packed)
    return time.perf_counter_ns()-start, offset_file, blocks_file


def shadow_query(index, display, rows_per_block, mode, q, title, author, offset, limit):
    # Same query grammar and LIMIT placement as the production native shard.
    query_limit = limit + offset
    term = q.strip()
    clauses, params = [], []
    doi = re.sub(r"^(?:https?://(?:dx\.)?doi\.org/|doi:)", "", term, flags=re.I)
    if re.fullmatch(r"10\.\d{4,9}/\S+", doi):
        clauses.append("items.rowid IN (SELECT item FROM dois WHERE doi=?)")
        params.append(doi.lower())
        term = ""
    elif re.fullmatch(r"(?:md5:)?[a-f0-9]{32}|[a-z0-9_]+:\S+", term, re.I):
        clauses.append("rid=?")
        params.append(native_aa.record_key(term))
        term = ""
    expression = match_expression(term, title, author)
    if expression:
        clauses.append(
            "items.rowid IN (SELECT rowid FROM terms WHERE terms MATCH ? LIMIT ? OFFSET ?)"
        )
        if len(clauses) > 1:
            params.extend([expression, -1, 0])
        else:
            params.extend([expression, query_limit, 0])
    if not clauses:
        return []
    with (closing(readonly(index)) as db, display[0].open("rb") as table,
          display[1].open("rb") as data):
        matches = db.execute(
            "SELECT rowid,rid FROM items WHERE " + " AND ".join(clauses) + " LIMIT ? OFFSET ?",
            [*params, query_limit, 0],
        )
        # Cache blocks for one top-k request, never across timed requests.
        decoded = {}
        hits = []
        for rowid, rid in islice(matches, offset, None):
            block, local = divmod(rowid-1, rows_per_block)
            if block not in decoded:
                table.seek(BLOCK.size*block)
                position, packed_len = BLOCK.unpack(table.read(BLOCK.size))
                data.seek(position)
                raw = zlib.decompress(data.read(packed_len))
                decoded[block] = json.loads(raw) if mode == "array" else raw.split(b"\n")
            row = decoded[block][local]
            if mode == "jsonl":
                row = json.loads(row)
            hits.append(native_aa.hit(db, dict(zip(DISPLAY_COLUMNS, row, strict=True), rid=rid)))
        return hits


def cases():
    public = [(name, q, title, author, 0, 20) for name, q, title, author, _ in bench.GOLDEN]
    return public + [
        ("broad", "", "forest", "", 0, 20),
        ("broad-offset-20", "", "forest", "", 20, 20),
        ("broad-offset-200", "", "forest", "", 200, 20),
        ("multitoken", "forest river", "", "", 0, 20),
        ("combined", "", "forest", "morin", 0, 20),
        ("unicode-broad", "", "水 環境", "", 0, 20),
        ("arabic-broad", "", "نهر تاريخ", "", 0, 20),
        ("latin-diacritics-broad", "", "rivière forêt", "", 0, 20),
        ("shared-doi", "10.5555/swarm-shared", "", "", 0, 20),
        ("exact-with-field", "md5:" + bench.rid(1), "quartz", "alvarez", 0, 20),
        ("exact-field-miss", "md5:" + bench.rid(1), "lichen", "", 0, 20),
        ("edition-page", "quartz zephyr", "", "", 1, 1),
        ("many-results", "", "forest", "", 0, 100),
    ]


def percentile(values, percent):
    seq = sorted(values)
    return seq[(len(seq)*percent+99)//100-1]


def summary(values):
    return {f"p{p}_ns": percentile(values, p) for p in (50, 95, 99)}


def trial(index, display, block, mode, reps):
    tests = cases()
    results = {}
    parity = sha256()
    baseline, prototype = defaultdict(list), defaultdict(list)
    # First run prewarms both paths, establishes exact ordered hit parity.
    for name, *args in tests:
        expected = native_aa.search(*args)
        actual = shadow_query(index, display, block, mode, *args)
        if expected != actual:
            raise ValueError(f"ordered hit mismatch on {name}")
        results[name] = expected
        parity.update(json.dumps((name, actual), ensure_ascii=False,
                                 sort_keys=True, separators=(",", ":")).encode())
    if sum(len(hits) >= 20 for hits in results.values()) < 7:
        raise ValueError("benchmark lacks broad top-k positives")
    for i in range(reps):
        for j, (name, *args) in enumerate(tests):
            arms = [
                (baseline, lambda: native_aa.search(*args)),
                (prototype, lambda: shadow_query(index, display, block, mode, *args)),
            ]
            if (i+j) % 2:
                arms.reverse()
            for metric, execute in arms:
                then = time.perf_counter_ns()
                hits = execute()
                metric[name].append(time.perf_counter_ns()-then)
                if hits != results[name]:
                    raise ValueError(f"result drift on {name}")
    all_b = sum(baseline.values(), [])
    all_p = sum(prototype.values(), [])
    top = [name for name, hits in results.items() if len(hits) >= 20 and name != "many-results"]
    return dict(
        cases=len(tests), repeats=reps, samples_per_arm=len(all_b),
        exact_hit_comparisons=len(tests)*(1+reps),
        queries=[dict(name=name, hit_count=len(results[name]),
                      sqlite=summary(baseline[name]), compact=summary(prototype[name]))
                 for name, *_ in tests],
        sqlite_mixed=summary(all_b), compact_mixed=summary(all_p),
        sqlite_top20_positive=summary(sum((baseline[name] for name in top), [])),
        compact_top20_positive=summary(sum((prototype[name] for name in top), [])),
        median_paired_ratio=statistics.median(p/b for p,b in zip(all_p,all_b,strict=True)),
        parity_sha256=parity.hexdigest(),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rows", type=int, default=250_000)
    parser.add_argument("--repeats", type=int, default=24)
    parser.add_argument("--reverse", action="store_true", help="Reverse prototype construction order")
    parser.add_argument("--workspace-budget", type=int, default=384*1024**2)
    args = parser.parse_args()
    if not 10_000 <= args.rows <= 250_000 or args.repeats < 2 or args.output.exists():
        parser.error("this spike permits 10k to 250k rows, multiple repeats, and a new output")
    if args.workspace_budget < 64*1024**2 or shutil.disk_usage(args.workspace).free < args.workspace_budget:
        parser.error("not enough free space for the explicit benchmark workspace budget")
    with tempfile.TemporaryDirectory(dir=args.workspace, prefix="swarm-query-spike-") as name:
        root = Path(name)
        oracle, index = root / "native_aa.db", root / "shadow.db"
        fixture = root / "aarecords__0.json.gz"
        target_cap = args.workspace_budget//3
        native_aa.DB = oracle
        generated = bench.write_fixture(fixture, args.rows, args.workspace_budget//6)
        accepted = native_aa.import_shard(fixture, max_db_bytes=target_cap)
        db_total = oracle.stat().st_blocks*512
        build_ns = build_shadow(oracle, index, target_cap)
        index_total = index.stat().st_blocks*512
        trials = []
        layouts = ((64,"array"),(64,"jsonl"),(32,"jsonl"))
        if args.reverse:
            layouts = layouts[::-1]
        for size, mode in layouts:
            variant = root / f"{size}-{mode}"
            variant.mkdir()
            comp_ns, *files = build_display(oracle, variant, size, mode)
            report = trial(index, files, size, mode, args.repeats)
            display_total = sum(p.stat().st_blocks*512 for p in files)
            trials.append(dict(report, rows_per_block=size, display_encoding=mode,
                               display_build_ns=comp_ns, index_allocated_bytes=index_total,
                               display_allocated_bytes=display_total,
                               compact_allocated_bytes=index_total+display_total))
            if bench.allocations(root)[1] > args.workspace_budget:
                raise ValueError("sampled benchmark exceeded workspace budget")
            for p in files:
                p.unlink()
            variant.rmdir()
        usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        out = dict(schema=1, fixture=generated, accepted=accepted,
                   workspace_budget=args.workspace_budget, sqlite_allocated_bytes=db_total,
                   compact_index_build_ns=build_ns, peak_process_rss_bytes=usage*(1 if sys.platform=="darwin" else 1024),
                   python=sys.version, platform=platform.platform(), sqlite=sqlite3.sqlite_version,
                   zlib=zlib.ZLIB_RUNTIME_VERSION, trials=trials, reversed_layout_order=args.reverse,
                   scope="Synthetic matched exact ordered metadata hits through a physically compact shadow index, not a shipping format. Alternating AB/BA, warm OS, no cross-query display cache; single catalog shard; excludes UI/network.")
        with args.output.open("x") as sink:
            json.dump(out, sink, indent=2, sort_keys=True)
            sink.write("\n")


if __name__ == "__main__":
    main()
