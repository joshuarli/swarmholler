"""Synthetic, end-to-end compact-display experiment; never a product backend."""
import argparse
from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from contextlib import closing
import gzip
from hashlib import sha256
import io
from itertools import chain, islice
import json
from pathlib import Path
import platform
import re
import resource
import shutil
import sqlite3
import statistics
import subprocess
import struct
import sys
import tempfile
import time
from threading import Event, Thread
from typing import IO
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
FLAT_DOI_SQL = "CREATE TABLE dois(doi TEXT COLLATE NOCASE, item INTEGER, PRIMARY KEY(doi,item)) WITHOUT ROWID;"
PREFIX_DOI_SQL = """
CREATE TABLE doi_stems(stem TEXT UNIQUE NOT NULL);
CREATE TABLE dois(stem INTEGER, tail TEXT COLLATE NOCASE, item INTEGER,
 PRIMARY KEY(stem,tail,item)) WITHOUT ROWID;
"""
SHADOW_SCHEMA = f"""
CREATE TABLE items(rid BLOB UNIQUE NOT NULL);
{FLAT_DOI_SQL}
CREATE TABLE releases(path TEXT UNIQUE NOT NULL);
CREATE VIRTUAL TABLE terms USING fts5(title,author,content='',
 tokenize='unicode61 remove_diacritics 2',detail=column,columnsize=0);
"""


def readonly(path: Path) -> sqlite3.Connection:
    return sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)


def build_shadow(oracle: Path, path: Path, max_bytes: int) -> int:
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


def build_display(oracle: Path, root: Path, rows_per_block: int, mode: str) -> tuple[int, Path, Path]:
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


def shadow_query(index: Path, display: tuple[Path, Path], rows_per_block: int, mode: str,
                 q: str, title: str, author: str, offset: int, limit: int, *,
                 prefix_doi: bool = False) -> list[Mapping[str, object]]:
    # Same query grammar and LIMIT placement as the production native shard.
    query_limit = limit + offset
    term = q.strip()
    clauses: list[str] = []
    params: list[str | bytes | int] = []
    doi = re.sub(r"^(?:https?://(?:dx\.)?doi\.org/|doi:)", "", term, flags=re.I)
    if re.fullmatch(r"10\.\d{4,9}/\S+", doi):
        normalized = doi.lower()
        if prefix_doi:
            clauses.append(
                "items.rowid IN (SELECT item FROM dois WHERE stem="
                "(SELECT rowid FROM doi_stems WHERE stem=?) AND tail=?)"
            )
            params.extend(split_doi(normalized))
        else:
            clauses.append("items.rowid IN (SELECT item FROM dois WHERE doi=?)")
            params.append(normalized)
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
        hits: list[Mapping[str, object]] = []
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


def cases() -> list[tuple[str, str, str, str, int, int]]:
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


def percentile(values: list[int], percent: int) -> int:
    seq = sorted(values)
    return seq[(len(seq)*percent+99)//100-1]


def summary(values: list[int]) -> dict[str, int]:
    return {f"p{p}_ns": percentile(values, p) for p in (50, 95, 99)}


def trial(index: Path, display: tuple[Path, Path], block: int, mode: str,
          reps: int, *, prefix_doi: bool = False) -> dict[str, object]:
    tests = cases()
    results = {}
    parity = sha256()
    baseline: dict[str, list[int]] = defaultdict(list)
    prototype: dict[str, list[int]] = defaultdict(list)
    # First run prewarms both paths, establishes exact ordered hit parity.
    for name, q, title, author, offset, limit in tests:
        expected = native_aa.search(q, title, author, offset, limit)
        actual = shadow_query(index, display, block, mode, q, title, author, offset, limit, prefix_doi=prefix_doi)
        if expected != actual:
            raise ValueError(f"ordered hit mismatch on {name}")
        results[name] = expected
        parity.update(json.dumps((name, actual), ensure_ascii=False,
                                 sort_keys=True, separators=(",", ":")).encode())
    if sum(len(hits) >= 20 for hits in results.values()) < 7:
        raise ValueError("benchmark lacks broad top-k positives")
    for i in range(reps):
        for j, (name, q, title, author, offset, limit) in enumerate(tests):
            arms = [(baseline, False), (prototype, True)]
            if (i+j) % 2:
                arms.reverse()
            for metric, compact in arms:
                then = time.perf_counter_ns()
                if compact:
                    hits = shadow_query(index, display, block, mode, q, title, author, offset, limit,
                                        prefix_doi=prefix_doi)
                else:
                    hits = native_aa.search(q, title, author, offset, limit)
                metric[name].append(time.perf_counter_ns()-then)
                if hits != results[name]:
                    raise ValueError(f"result drift on {name}")
    all_b = list(chain.from_iterable(baseline.values()))
    all_p = list(chain.from_iterable(prototype.values()))
    top = [name for name, hits in results.items() if len(hits) >= 20 and name != "many-results"]
    return dict(
        cases=len(tests), repeats=reps, samples_per_arm=len(all_b),
        exact_hit_comparisons=len(tests)*(1+reps),
        queries=[dict(name=name, hit_count=len(results[name]),
                      sqlite=summary(baseline[name]), compact=summary(prototype[name]))
                 for name, *_ in tests],
        sqlite_mixed=summary(all_b), compact_mixed=summary(all_p),
        sqlite_top20_positive=summary(list(chain.from_iterable(baseline[name] for name in top))),
        compact_top20_positive=summary(list(chain.from_iterable(prototype[name] for name in top))),
        median_paired_ratio=statistics.median(p/b for p,b in zip(all_p,all_b,strict=True)),
        parity_sha256=parity.hexdigest(),
    )


def split_doi(doi: str) -> tuple[str, str]:
    stem, slash, tail = doi.partition("/")
    return (stem + slash, tail) if slash else ("", doi)


def add_factored_dois(
    db: sqlite3.Connection, item: int, dois: Sequence[str], ids: dict[str, int],
) -> None:
    for doi in dois:
        stem, tail = split_doi(doi.strip().lower())
        key = ids.get(stem)
        if key is None:
            inserted = db.execute("INSERT OR IGNORE INTO doi_stems(stem) VALUES(?)", (stem,))
            if inserted.rowcount:
                key = inserted.lastrowid
            else:
                known = db.execute("SELECT rowid FROM doi_stems WHERE stem=?", (stem,)).fetchone()
                key = known[0] if known is not None else None
            if not isinstance(key, int):
                raise sqlite3.DatabaseError("missing compact DOI stem")
            if len(ids) == 4096:
                ids.clear()
            ids[stem] = key
        db.execute("INSERT OR IGNORE INTO dois VALUES(?,?,?)", (key, tail, item))


def direct_core(stream: IO[bytes], stage: Path, expected_sha256: str,
                max_index_bytes: int, max_display_bytes: int, *, prefix_doi: bool) -> int:
    """Build an intentionally experimental index/display pair in one forward pass."""
    source = native_aa.HashingReader(stream)
    rows: list[tuple[object, ...]] = []
    doi_ids: dict[str, int] = {}
    accepted = 0
    offset_file = stage / "display.offsets"
    data_file = stage / "display.blocks"
    with (closing(sqlite3.connect(stage / "index.db")) as db, db,
          gzip.GzipFile(fileobj=source, mode="rb") as parsed,
          offset_file.open("xb") as offsets, data_file.open("xb") as data):
        db.executescript("PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;")
        page_size = db.execute("PRAGMA page_size").fetchone()[0]
        cap = max_index_bytes // page_size
        if cap < 1 or db.execute(f"PRAGMA max_page_count={cap}").fetchone()[0] > cap:
            raise OSError("cannot enforce the compact index byte limit")
        db.executescript(SHADOW_SCHEMA.replace(FLAT_DOI_SQL, PREFIX_DOI_SQL) if prefix_doi else SHADOW_SCHEMA)

        def flush() -> None:
            if not rows:
                return
            raw = b"\n".join(
                json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode()
                for row in rows
            )
            compressed = zlib.compress(raw, 3)
            if offsets.tell() + BLOCK.size + data.tell() + len(compressed) > max_display_bytes:
                raise OSError("compact display limit exceeded")
            offsets.write(BLOCK.pack(data.tell(), len(compressed)))
            data.write(compressed)
            rows.clear()

        for raw in native_aa.decode_rows(parsed, native_aa.MAX_RECORD_BYTES):
            src = raw.get("_source", raw)
            data_row = src["file_unified_data"]
            key: object = src.get("id") or raw.get("_id")
            if not key:
                raise ValueError("Missing metadata record ID")
            if not isinstance(key, str):
                raise TypeError("Metadata ID must be text")
            rid = native_aa.record_key(key)
            insert = db.execute("INSERT INTO items VALUES(?) ON CONFLICT(rid) DO NOTHING", (rid,))
            if not insert.rowcount:
                continue
            item = insert.lastrowid
            if item is None:
                raise sqlite3.DatabaseError("inserted record has no row ID")
            scimag_id, aac_files = native_aa.source_links(src, rid)
            paths = []
            for entry in native_aa.release_paths(src, data_row):
                name = entry["torrent_path"]
                if not isinstance(name, str):
                    raise TypeError("Torrent path must be text")
                db.execute("INSERT OR IGNORE INTO releases VALUES(?)", (name,))
                release = db.execute("SELECT rowid FROM releases WHERE path=?", (name,)).fetchone()
                if release is None:
                    raise sqlite3.DatabaseError("inserted release has no row ID")
                parts = [release[0], entry.get("collection", ""), entry.get("file_level1", ""),
                         entry.get("file_level2", "")]
                if not parts[2] and aac_files:
                    candidates = aac_files.get(name.rsplit("/", 1)[-1], ())
                    if len(candidates) == 1:
                        parts[2] = next(iter(candidates))
                extra = {k: v for k, v in entry.items()
                         if k not in ("torrent_path", "collection", "file_level1", "file_level2")}
                if extra:
                    parts.append(extra)
                paths.append(parts)
            title = data_row.get("title_best") or ""
            author = data_row.get("author_best") or ""
            dois = native_aa.text_values((data_row.get("identifiers_unified") or {}).get("doi"))
            if key.lower().startswith("doi:"):
                dois = [key[4:], *dois]
            lang = ",".join(native_aa.text_values(
                data_row.get("most_likely_language_codes") or data_row.get("language_codes")
            ))
            rows.append((
                title, author, data_row.get("year_best"), lang,
                data_row.get("extension_best"), data_row.get("content_type_best"),
                data_row.get("filesize_best"),
                json.dumps(paths, ensure_ascii=False, separators=(",", ":")) if paths else None,
                dois[0] if dois else None, scimag_id,
            ))
            db.execute("INSERT INTO terms(rowid,title,author) VALUES(?,?,?)", (item, title, author))
            if prefix_doi:
                add_factored_dois(db, item, dois, doi_ids)
            else:
                db.executemany("INSERT OR IGNORE INTO dois VALUES(?,?)",
                               ((doi.strip().lower(), item) for doi in dois))
            accepted += 1
            if len(rows) == 32:
                flush()
        if source.hash.hexdigest() != expected_sha256:
            raise ValueError("compact input SHA-256 does not match")
        if not accepted:
            raise ValueError("compact stream contained no records")
        flush()
        db.execute("INSERT INTO terms(terms) VALUES('integrity-check')")
        db.commit()
        if db.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
            raise sqlite3.DatabaseError("compact index quick check failed")
    if (stage / "index.db").stat().st_size > max_index_bytes:
        raise OSError("compact index limit exceeded")
    (stage / "receipt.json").write_text(json.dumps({
        "schema": "research.compact-32-jsonl.1",
        "record_count": accepted,
        "compressed_input_sha256": expected_sha256,
        "doi_layout": "prefix" if prefix_doi else "flat",
    }, sort_keys=True) + "\n")
    return accepted


def build_direct(stream: IO[bytes], destination: Path, digest: str,
                 max_index_bytes: int, max_display_bytes: int, *, prefix_doi: bool = False) -> int:
    # One writer in its own benchmark root. Never exposes a partially written
    # directory to readers, but does not claim concurrent/power-loss support.
    if destination.exists() or destination.is_symlink():
        raise FileExistsError(destination)
    with tempfile.TemporaryDirectory(dir=destination.parent, prefix=".compact-build-") as work:
        staged = Path(work) / "catalog"
        staged.mkdir()
        try:
            count = direct_core(stream, staged, digest, max_index_bytes, max_display_bytes, prefix_doi=prefix_doi)
        except sqlite3.Error as exc:
            if exc.sqlite_errorcode == sqlite3.SQLITE_FULL:
                raise OSError("compact index limit or filesystem full") from exc
            raise
        staged.rename(destination)
    return count


def confirm_prepublication_refusal(root: Path, *, prefix_doi: bool) -> tuple[list[str], list[str]]:
    fixture = tuple(bench.fixture_rows(8))
    raw = b"".join((json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n").encode()
                   for row in fixture)
    compressed = gzip.compress(raw, mtime=0)
    digest = sha256(compressed).hexdigest()
    corrupt = compressed[:-8] + bytes([compressed[-8] ^ 1]) + compressed[-7:]
    failures = [
        ("corrupt-trailer", corrupt, sha256(corrupt).hexdigest(), 1024**2, 1024**2, gzip.BadGzipFile),
        ("wrong-digest", compressed, "0"*64, 1024**2, 1024**2, ValueError),
        ("truncated-gzip", compressed[:-1], digest, 1024**2, 1024**2, EOFError),
        ("index-limit", compressed, digest, 4096, 1024**2, OSError),
        ("display-limit", compressed, digest, 1024**2, 10, OSError),
    ]
    result = []
    dest = root / "failure-witness"
    for label, payload, expected, index, display, error in failures:
        try:
            build_direct(io.BytesIO(payload), dest, expected, index, display, prefix_doi=prefix_doi)
        except error:
            if dest.exists() or any(root.glob(".compact-build-*")):
                raise AssertionError(f"{label} published files or left staging")
            result.append(label)
        else:
            raise AssertionError(f"{label} unexpectedly succeeded")
    multistream = gzip.compress(raw, mtime=0) + gzip.compress(raw, mtime=0) + b"\0" * 4096
    multi_digest = sha256(multistream).hexdigest()
    if build_direct(io.BytesIO(multistream), dest, multi_digest, 1024**2, 1024**2,
                    prefix_doi=prefix_doi) != len({row["_id"] for row in fixture}):
        raise AssertionError("concatenated gzip changed de-duplication")
    original = (dest/"receipt.json").read_bytes()
    try:
        build_direct(io.BytesIO(compressed), dest, digest, 1024**2, 1024**2, prefix_doi=prefix_doi)
    except FileExistsError:
        if (dest/"receipt.json").read_bytes() != original:
            raise AssertionError("refusal changed a published segment")
        result.append("existing-output-refused")
    else:
        raise AssertionError("published path was replaced")
    return result, ["members-and-padding-admitted"]


def checked_producer[T](count: int, ingest: Callable[[IO[bytes]], T]) -> T:
    producer_script = Path(__file__).resolve().parents[1] / "bench_stream.py"
    with subprocess.Popen([sys.executable, "-B", str(producer_script), "_produce", str(count)],
                          stdout=subprocess.PIPE) as producer:
        try:
            if producer.stdout is None:
                raise RuntimeError("unable to create synthetic producer pipe")
            value = ingest(producer.stdout)
            if producer.wait(timeout=5):
                raise RuntimeError("synthetic producer failed")
            return value
        finally:
            if producer.poll() is None:
                producer.terminate()
                try:
                    producer.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    producer.kill()
                    producer.wait()


def sampled[T](root: Path, run: Callable[[], T]) -> tuple[T, dict[str, int]]:
    stop = Event()
    peak = [0, 0]

    def estimate() -> None:
        logical, blocks = bench.allocations(root)
        peak[0] = max(peak[0], logical)
        peak[1] = max(peak[1], blocks)

    def sample() -> None:
        while not stop.wait(.01):
            estimate()

    sampler = Thread(target=sample)
    estimate()
    then = time.perf_counter_ns()
    sampler.start()
    try:
        result = run()
    finally:
        stop.set()
        sampler.join()
    estimate()
    return result, dict(elapsed_ns=time.perf_counter_ns()-then,
                        peak_logical_bytes=peak[0], peak_allocated_bytes=peak[1])


def direct_components(catalog: Path) -> dict[str, object]:
    sizes = {p.name: p.stat().st_size for p in catalog.iterdir()}
    with closing(readonly(catalog / "index.db")) as db:
        try:
            btrees = dict(db.execute("SELECT name,SUM(pgsize) FROM dbstat GROUP BY name"))
        except sqlite3.OperationalError as exc:
            if "no such table: dbstat" not in str(exc):
                raise
            btrees = None
        counts = {
            "doi_links": db.execute("SELECT count(*) FROM dois").fetchone()[0],
            "doi_stems": db.execute("SELECT count(*) FROM doi_stems").fetchone()[0]
            if db.execute("SELECT 1 FROM sqlite_schema WHERE name='doi_stems'").fetchone()
            else None,
        }
    return {"logical_files": sizes, "sqlite_btrees": btrees, **counts}


def compare_direct(args: argparse.Namespace) -> None:
    reference = json.loads(args.direct_reference.read_text())
    fixture = reference["fixture"]
    digest = fixture["gzip_sha256"]
    if not isinstance(digest, str) or not re.fullmatch(r"[a-f0-9]{64}", digest):
        raise ValueError("expected a pinned synthetic compressed digest")
    if fixture["rows"] != args.rows:
        raise ValueError("--rows must match the reference synthetic fixture")
    with tempfile.TemporaryDirectory(dir=args.workspace, prefix="swarm-direct-") as folder:
        root = Path(folder)
        failures = root / "failures"
        failures.mkdir()
        refused, positives = confirm_prepublication_refusal(failures, prefix_doi=args.prefix_doi)
        left, right = root / "staged", root / "direct"
        left.mkdir()
        right.mkdir()
        reference_db, shadow_db = left / "native_aa.db", left / "shadow.db"
        native_aa.DB = reference_db
        dest = right/"catalog"
        limit = args.workspace_budget//4
        shard_name = "aarecords__0.json.gz"

        def staged() -> tuple[int, tuple[Path, Path]]:
            accepted = checked_producer(args.rows, lambda source: native_aa.import_stream(
                source, shard_name, expected_sha256=digest, max_db_bytes=limit,
            ))
            if not isinstance(accepted, int):
                raise AssertionError("SQLite import did not return a record count")
            build_shadow(reference_db, shadow_db, limit)
            _, table, display = build_display(reference_db, left, 32, "jsonl")
            return accepted, (table, display)

        def direct() -> int:
            return checked_producer(args.rows, lambda source: build_direct(
                source, dest, digest, limit, limit//2, prefix_doi=args.prefix_doi,
            ))

        if args.reverse:
            direct_count, peak_direct = sampled(right, direct)
            (staged_count, layout), peak_staged = sampled(left, staged)
        else:
            (staged_count, layout), peak_staged = sampled(left, staged)
            direct_count, peak_direct = sampled(right, direct)
        if direct_count != staged_count:
            raise AssertionError("direct import changed accepted record count")
        if peak_staged["peak_allocated_bytes"] + peak_direct["peak_allocated_bytes"] > args.workspace_budget:
            raise OSError("sampled workspace allocation exceeded the declared run budget")
        staged_trial = trial(shadow_db, layout, 32, "jsonl", args.repeats)
        direct_trial = trial(dest/"index.db", (dest/"display.offsets", dest/"display.blocks"),
                             32, "jsonl", args.repeats, prefix_doi=args.prefix_doi)
        if direct_trial["parity_sha256"] != staged_trial["parity_sha256"]:
            raise AssertionError("direct search changed ordered hits")
        staged_peak = peak_staged["peak_allocated_bytes"]
        direct_peak = peak_direct["peak_allocated_bytes"]
        staged_installed = sum(p.stat().st_blocks*512 for p in (shadow_db, *layout))
        direct_installed = sum(p.stat().st_blocks*512 for p in dest.iterdir())
        receipt = dict(schema=1, fixture=fixture, accepted=direct_count,
                       staged=dict(peak_staged, installed_bytes=staged_installed, search=staged_trial),
                       direct=dict(peak_direct, installed_bytes=direct_installed, search=direct_trial,
                                   doi_layout="prefix" if args.prefix_doi else "flat",
                                   components=direct_components(dest)),
                       avoided_sampled_bytes=staged_peak-direct_peak,
                       negatives=refused, positives=positives,
                       build_order=["direct", "staged"] if args.reverse else ["staged", "direct"],
                       python=sys.version, sqlite=sqlite3.sqlite_version,
                       platform=platform.platform(), zero_input_staging_in_both_arms=True,
                       scope="Synthetic benchmark only. Both arms read the same independently SHA-256-verified pipe. Direct index/display writes occur in one pass; normal SQLite is still the product.")
        with args.output.open("x") as sink:
            json.dump(receipt, sink, indent=2, sort_keys=True)
            sink.write("\n")

def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rows", type=int, default=250_000)
    parser.add_argument("--repeats", type=int, default=24)
    parser.add_argument("--direct-reference", type=Path, help="Build 32-row compact files directly from the synthetic gzip pipe")
    parser.add_argument("--prefix-doi", action="store_true", help="Factor DOI stems in the direct compact research arm")
    parser.add_argument("--reverse", action="store_true", help="Reverse prototype construction order")
    parser.add_argument("--workspace-budget", type=int, default=384*1024**2)
    args = parser.parse_args()
    if not 10_000 <= args.rows <= 250_000 or args.repeats < 2 or args.output.exists():
        parser.error("this spike permits 10k to 250k rows, multiple repeats, and a new output")
    if args.workspace_budget < 64*1024**2 or shutil.disk_usage(args.workspace).free < args.workspace_budget:
        parser.error("not enough free space for the explicit benchmark workspace budget")
    if args.prefix_doi and args.direct_reference is None:
        parser.error("--prefix-doi requires --direct-reference")
    if args.direct_reference is not None:
        compare_direct(args)
        return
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
            comp_ns, table, payload = build_display(oracle, variant, size, mode)
            files = (table, payload)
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
