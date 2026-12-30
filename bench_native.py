"""Measure the offline native shard path with deterministic synthetic metadata."""
import argparse
from collections import Counter
from collections.abc import Iterator, Sequence
from contextlib import closing
import gzip
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import resource
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
from typing import TypedDict

import native_aa
from catalog_types import json_object

GIB = 1024**3
SEED = 414251
DEFAULT_ROWS = 10_000
# Invented benchmark text; variation is intentional, not a model of any corpus.
VOCAB = (
    ("eng", "river stone moss forest copper meadow winter weaving grain astronomy atlas archive history"),
    ("fra", "rivière forêt cuivre hiver tissage blé astronomie mémoire herbiers géographie"),
    ("deu", "Fluss Stein Moos Wald Kupfer Winter Weberei Getreide Gedächtnis Geographie"),
    ("spa", "río piedra musgo bosque cobre invierno tejido grano astronomía archivos geografía"),
    ("jpn", "水 環境 物理 歴史 植物 冬 星 研究 地域 文献 集"),
    ("ara", "نهر حجر غابة نحاس شتاء نسيج حبوب فلك أطلس تاريخ"),
)
SURNAMES = "Morin Vela Oliveira Arai Lindholm Farah Nyström al-Hadi Soto Keller Özdemir Sitara Moreau Costa".split()
GIVEN = "Ada Leila Claire Léon Haru Inez Mara Sol Nils Raúl Yuki Tess".split()
ANCHORS = (
    ("Quartz Zephyr", "Zoë Álvarez", "2003", ["10.5555/swarm-fixture-1", "10.5555/swarm-fixture-alt"]),
    ("Quartz Zephyr: Second Edition", "Zoë Álvarez", "2014", ["10.5555/swarm-fixture-2"]),
    ("雪 解氷 自然", "佐藤 美紀", "2019", []),
    ("Écologie du rivage", "Leïla Morin", "1997", []),
)
def rid(key: int) -> str:
    # Uniformly distributed 16-byte binary keys approximate catalog hashes.
    return hashlib.blake2s(f"swarm-bench-v1:{key}".encode(), digest_size=16).hexdigest()


GOLDEN = (
    ("exact", "md5:" + rid(1), "", "", (1,)),
    ("doi", "https://doi.org/10.5555/SWARM-FIXTURE-ALT", "", "", (1,)),
    ("editions", "quartz zephyr", "", "", (1, 2)),
    ("field_prefix", "", "quar*", "alvarez", (1, 2)),
    ("unicode", "", "雪 解氷", "", (3,)),
    ("diacritics", "ecologie rivage", "", "", (4,)),
    ("empty", "", "", "", ()),
    ("miss", "nonexistent-bibliographic-needle", "", "", ()),
)


class SyntheticFile(TypedDict):
    title_best: str
    author_best: str
    year_best: str | None
    most_likely_language_codes: list[str]
    extension_best: str | None
    content_type_best: str
    filesize_best: int | None
    identifiers_unified: dict[str, list[str]]


class SyntheticSource(TypedDict):
    file_unified_data: SyntheticFile


class SyntheticRecord(TypedDict):
    _id: str
    _source: SyntheticSource


def fixture_rows(count: int) -> Iterator[SyntheticRecord]:
    """Generate a strict prefix-stable stream, with deterministic duplicate IDs."""
    rng = random.Random(SEED)
    for index in range(count):
        key = index + 1
        if index < len(ANCHORS):
            title, author, year, doi = ANCHORS[index]
            lang = ("eng", "eng", "jpn", "fra")[index]
        elif index == len(ANCHORS):
            key = 1
            title, author, year, doi = ("Conflicting metadata, same identifier", "", "", [])
            lang = "eng"
        else:
            lang, vocabulary = VOCAB[rng.choices(range(len(VOCAB)), [55, 12, 8, 10, 8, 7])[0]]
            words = vocabulary.split()
            title = " ".join(rng.choices(words, k=rng.randint(3, 14)))
            if index % 173 == 0:
                title += " — " + " ".join(rng.choices(words, k=100))
            author = ""
            if rng.randrange(10):
                people = []
                for _ in range(rng.choices([1, 2, 3, 4], [66, 22, 10, 2])[0]):
                    prefix = rng.choice(GIVEN)
                    surname = rng.choice(SURNAMES)
                    numeral = rng.randrange(1, 31) if rng.randrange(3) == 0 else None
                    people.append(f"{prefix} {surname}" + (f" {numeral}" if numeral else ""))
                author = "; ".join(people)
            year = str(rng.randint(1880, 2024)) if rng.randrange(11) else None
            doi = [f"10.{rng.randrange(1000, 1025)}/q{rng.getrandbits(42):011x}"] if rng.randrange(3) else []
            if doi and index % 101 == 0:
                doi.append("10.5555/swarm-shared")
            if 0 < index % 211 < 2 and index > len(ANCHORS) + 1:
                key = index
        data: SyntheticFile = {
            "title_best": title, "author_best": author, "year_best": year,
            "most_likely_language_codes": [lang] if index % 7 else [lang, "eng"],
            "extension_best": ("pdf", "epub", "djvu", None)[index % 4],
            "content_type_best": ("book_nonfiction", "journal_article")[index % 2],
            "filesize_best": rng.randrange(50_000, 40_000_000) if index % 13 else None,
            "identifiers_unified": {"doi": doi},
        }
        yield {"_id": "md5:" + rid(key), "_source": {"file_unified_data": data}}


def write_fixture(path: Path, count: int, max_bytes: int | None = None) -> dict[str, object]:
    if count < len(ANCHORS) + 1:
        raise ValueError("fixture needs the golden rows and their duplicate")
    totals: Counter[str] = Counter()
    languages: Counter[str] = Counter()
    sample_authors = set()
    hashes = hashlib.sha256()
    # Raw uncompressed records are never written to disk.
    with path.open("xb") as sink, gzip.GzipFile(filename="", mode="wb", fileobj=sink, mtime=0, compresslevel=3) as stream:
        for index, raw in enumerate(fixture_rows(count)):
            data = raw["_source"]["file_unified_data"]
            line = (json.dumps(raw, ensure_ascii=False, separators=(",", ":")) + "\n").encode()
            stream.write(line)
            if max_bytes is not None and index % 1024 == 0 and sink.tell() >= max_bytes:
                raise ValueError("compressed fixture exceeded benchmark budget")
            hashes.update(line)
            totals["jsonl_bytes"] += len(line)
            totals["title_bytes"] += len(data["title_best"].encode())
            totals["author_bytes"] += len(data["author_best"].encode())
            totals["doi_entries"] += len(data["identifiers_unified"]["doi"])
            totals["missing_author"] += not data["author_best"]
            totals["missing_year"] += data["year_best"] is None
            totals["largest_record"] = max(totals["largest_record"], len(line))
            languages[data["most_likely_language_codes"][0]] += 1
            if index < 10_000:
                sample_authors.add(data["author_best"])
    with path.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    return dict(totals, seed=SEED, rows=count, gzip_sha256=digest,
                jsonl_sha256=hashes.hexdigest(), languages=languages,
                distinct_authors_in_first_10k=len(sample_authors))


def allocations(root: Path) -> tuple[int, int]:
    logical, allocated, seen = 0, 0, set()
    for path in root.rglob("*"):
        try:
            stat = path.stat(follow_symlinks=False)
        except FileNotFoundError:
            continue
        key = (stat.st_dev, stat.st_ino)
        if not (stat.st_mode & 0o170000 == 0o100000) or key in seen:
            continue
        seen.add(key)
        logical += stat.st_size
        allocated += stat.st_blocks * 512
    return logical, allocated


def database_stats(path: Path) -> dict[str, object]:
    stat = path.stat()
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        counts: dict[str, object] = dict(db.execute("SELECT 'records', count(*) FROM items UNION ALL SELECT 'doi_entries', count(*) FROM dois"))
        counts.update(
            page_count=db.execute("PRAGMA page_count").fetchone()[0],
            page_size=db.execute("PRAGMA page_size").fetchone()[0],
            freelist=db.execute("PRAGMA freelist_count").fetchone()[0],
            inventory=db.execute("SELECT sha256,name,records FROM shards").fetchone(),
        )
        try:
            counts["dbstat_bytes"] = dict(db.execute("SELECT name, sum(pgsize) FROM dbstat GROUP BY name"))
        except sqlite3.OperationalError as exc:
            if "no such table: dbstat" not in str(exc):
                raise
            counts["dbstat_bytes"] = None
        counts["exact_plan"] = db.execute("EXPLAIN QUERY PLAN SELECT * FROM items WHERE rid=?", (b"x"*16,)).fetchall()
    return dict(counts, logical_bytes=stat.st_size, allocated_bytes=stat.st_blocks * 512)


def child_ingest(workspace: Path) -> dict[str, int | float | None]:
    native_aa.DB = workspace / "native_aa.db"
    usage = resource.getrusage(resource.RUSAGE_SELF)
    start = time.perf_counter()
    count = native_aa.import_shard(workspace / "aarecords__0.json.gz")
    end = resource.getrusage(resource.RUSAGE_SELF)
    try:
        io = dict(line.split(": ") for line in Path("/proc/self/io").read_text().splitlines())
    except OSError:
        io = {}
    return dict(records=count, elapsed_s=time.perf_counter()-start,
                user_s=end.ru_utime-usage.ru_utime, sys_s=end.ru_stime-usage.ru_stime,
                peak_rss_bytes=end.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
                linux_process_write_bytes=int(io["write_bytes"]) if "write_bytes" in io else None)


def sample_import(workspace: Path, budget: int) -> dict[str, object]:
    start = time.perf_counter()
    current = allocations(workspace)
    peak = list(current)
    if current[1] >= budget:
        raise ValueError("fixture alone meets or exceeds allocated-byte budget")
    receipt = workspace / "ingest-metrics.json"
    command = [sys.executable, "-B", str(Path(__file__).resolve()), "_ingest", str(workspace), str(receipt)]
    with subprocess.Popen(command, stdout=subprocess.DEVNULL) as child:
        try:
            while True:
                current = allocations(workspace)
                peak = list(map(max, peak, current))
                if current[1] > budget:
                    raise ValueError("benchmark exceeded sampled allocated-byte budget")
                if child.poll() is not None:
                    break
                time.sleep(.01)
        finally:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
    if child.returncode != 0:
        raise RuntimeError(f"native shard import failed with status {child.returncode}")
    metrics = json_object(receipt.read_text())
    records, elapsed = metrics["records"], metrics["elapsed_s"]
    if not isinstance(records, int) or not isinstance(elapsed, int | float):
        raise ValueError("invalid staged benchmark counters")
    added_disk = peak[1] - (workspace / "aarecords__0.json.gz").stat().st_blocks * 512
    return dict(metrics, sampler_elapsed_s=time.perf_counter()-start, budget_bytes=budget,
                peak_logical_bytes=peak[0], peak_allocated_bytes=peak[1],
                peak_allocated_beyond_input_bytes=added_disk,
                rows_per_second=records/elapsed)


def query(workspace: Path, repeats: int, count: int) -> dict[str, object]:
    native_aa.DB = workspace / "native_aa.db"
    expected_broad, seen = [], set()
    for raw in fixture_rows(count):
        key = raw["_id"][4:]
        if key not in seen and "forest" in raw["_source"]["file_unified_data"]["title_best"].split():
            expected_broad.append(key)
            if len(expected_broad) == 20:
                break
        seen.add(key)
    cases = tuple((name, q, title, author, tuple(map(rid, keys))) for name, q, title, author, keys in GOLDEN)
    cases += (("broad", "", "forest", "", tuple(expected_broad)),)
    timings = []
    observed = {}
    for order in range(repeats+1):
        for name, q, title, author, keys in cases:
            start = time.perf_counter_ns()
            hits = native_aa.search(q=q, title=title, author=author, limit=20)
            duration = time.perf_counter_ns() - start
            got = tuple(hit["md5"] for hit in hits)
            if got != keys:
                raise ValueError(f"golden {name}: expected {keys}, found {got}")
            if order == 0:
                observed[name] = dict(count=len(hits), first_pass_ns=duration)
            else:
                timings.append(duration)
    page = native_aa.search(q="quartz zephyr", offset=1, limit=1)
    if len(page) != 1 or page[0]["md5"] != rid(2):
        raise ValueError("pagination changed the expected edition")
    for row in native_aa.search(q="quartz zephyr"):
        name = row["title"]
        if not isinstance(name, str):
            raise ValueError("benchmark hit lacks a text title")
        if name.startswith("Conflicting"):
            raise ValueError("duplicate record replaced the first edition")
    timings.sort()
    def percentile(p: int) -> int:
        index = (len(timings)*p+99)//100-1
        return timings[index]
    return dict(cases=observed, warm_samples=len(timings),
                warm_ns={"p50": percentile(50), "p95": percentile(95), "p99": percentile(99)},
                cache_note="First pass after import, OS cache unflushed. Warm repetitions reopen normal read-only SQLite connections.")


def main(argv: Sequence[str] | None = None) -> None:
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv and argv[0] == "_ingest":
        _, workspace, receipt = argv
        Path(receipt).write_text(json.dumps(child_ingest(Path(workspace))))
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=DEFAULT_ROWS)
    parser.add_argument("--workspace", type=Path, default=Path(tempfile.gettempdir()))
    parser.add_argument("--budget-bytes", type=int, default=GIB, help="Sampled benchmark workspace ceiling")
    parser.add_argument("--fixture-only", action="store_true", help="Write the deterministic compressed fixture to --output")
    parser.add_argument("--output", type=Path, required=True, help="New report file, or a new .json.gz with --fixture-only")
    parser.add_argument("--repeats", type=int, default=20)
    parser.add_argument("--source-revision", required=True, help="Record exact source revision under test")
    args = parser.parse_args(argv)
    if args.rows < len(ANCHORS) + 1 or args.repeats < 1 or args.budget_bytes < 1:
        parser.error("rows must be at least 5; repeats and budget must be positive")
    if args.output.exists():
        parser.error("output already exists")
    if args.fixture_only:
        fixture = write_fixture(args.output, args.rows, args.budget_bytes)
        print(json.dumps(fixture, sort_keys=True))
        return
    workspace_root = args.workspace.resolve(strict=True)
    if shutil.disk_usage(workspace_root).free < args.budget_bytes:
        parser.error("workspace does not have the requested benchmark budget free")
    with tempfile.TemporaryDirectory(prefix="swarm-bench-", dir=workspace_root) as directory:
        workspace = Path(directory)
        fixture = workspace / "aarecords__0.json.gz"
        fixture_stats = write_fixture(fixture, args.rows, args.budget_bytes)
        fixture_stats.update(logical_bytes=fixture.stat().st_size,
                             allocated_bytes=fixture.stat().st_blocks * 512)
        build = sample_import(workspace, args.budget_bytes)
        db = database_stats(workspace / "native_aa.db")
        if db["records"] != build["records"] or db["inventory"] != (fixture_stats["gzip_sha256"], fixture.name, db["records"]):
            raise ValueError("inventory digest or record count did not reconcile")
        allocated, records = db["allocated_bytes"], db["records"]
        if not isinstance(allocated, int) or not isinstance(records, int):
            raise ValueError("benchmark database counts are not integers")
        db["allocated_bytes_per_record"] = allocated / records
        q = query(workspace, args.repeats, args.rows)
        result = dict(schema=1, source_revision=args.source_revision, platform=platform.platform(),
                      python=sys.version, sqlite=sqlite3.sqlite_version,
                      cpu_count=os.cpu_count(), fixture=fixture_stats, ingestion=build,
                      database=db, search=q, scope="Synthetic native metadata shard; no network.",
                      measurement_note="10 ms polling is a lower bound on peak regular-file bytes; hardlinks counted once. Excludes filesystem metadata and externally stored input. No OS caches were dropped.")
        with args.output.open("x") as out:
            json.dump(result, out, indent=2, sort_keys=True)
            out.write("\n")


if __name__ == "__main__":
    main()
