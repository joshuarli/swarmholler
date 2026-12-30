"""Build a shadow of the installed core slice and compare complete offline searches."""

from contextlib import closing
import hashlib
import json
from pathlib import Path
import platform
import resource
import shutil
import sqlite3
import statistics
import sys
import tempfile
import time

from benchmarks import compact_metadata as compact
import metadata_core as core
from metadata import snapshot
from native_aa import publish_database

ROOT = core.ROOT / "metadata-compact-v2"
QUERIES = [
    ("quantum", "", "", 0), ("quantum", "", "", 15), ("the", "", "", 200),
    ("a*", "", "", 0), ("do*", "", "", 40), ("science history", "", "", 0),
    ("", "quant*", "", 0), ("", "", "smith", 0), ("", "the", "smith", 0),
    ("café", "", "", 0), ("cafe", "", "", 0), ("雪", "", "", 0),
    ("oclc:22366642", "", "", 0), ("aarecord_id:oclc:22366642", "", "", 0),
    ("doi:10.1016/0040-4039(76)80119-0", "", "", 0),
    ("10.1016/0040-4039(76)80119-0", "nonexistent", "", 0),
    ("absentneedlexyz", "", "", 0), ("", "", "", 0),
]


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def qualify(root: Path, family: str, rows: int, keys: int) -> dict[str, object]:
    original = core.segment(family)
    prefix = core.pinned(family)
    target = root / (family + ".db")
    components: dict[str, int] = {}
    with closing(sqlite3.connect(original.as_uri() + "?mode=ro", uri=True)) as source:
        core.verify(source, prefix)

        def build(db: sqlite3.Connection) -> int:
            components.update(compact.build(source, db, prefix, rows, keys))
            return compact.verify(source, db, prefix)["display"]

        with tempfile.TemporaryDirectory(dir=root) as folder:
            candidate = target if not target.exists() else Path(folder) / target.name
            publish_database(candidate, core.SEGMENT_LIMIT, core.RESERVE + core.SEGMENT_LIMIT, build)
            if digest(candidate) != digest(target):
                raise ValueError(f"Different compact rebuild for {family}")
        with closing(sqlite3.connect(target.as_uri() + "?mode=ro", uri=True)) as db:
            verified = compact.verify(source, db, prefix)
            pages = dict(db.execute("SELECT name,sum(pgsize) FROM dbstat GROUP BY name"))
        source_pages = dict(source.execute("SELECT name,sum(pgsize) FROM dbstat GROUP BY name"))
    stat = target.stat()
    total = sum(p["rows"] for p in snapshot()["partitions"] if p["collection"] == family)
    projection = ((total - core.PREFIX_ROWS) * max(stat.st_size, stat.st_blocks * 512)
                  + core.PREFIX_ROWS - 1) // core.PREFIX_ROWS
    return dict(family=family, source_sha256=digest(original), source_bytes=original.stat().st_size,
                source_pages=source_pages, sha256=digest(target), file_bytes=stat.st_size,
                allocated_bytes=stat.st_blocks * 512, pages=pages, verified=verified,
                component_bytes=components, projected_remaining=projection)


def trials(root: Path) -> dict[str, object]:
    expected = [core.search(*query, 20) for query in QUERIES]
    samples: dict[str, list[int]] = {"reference": [], "compact": []}
    for trial in range(6):
        for name in (list(samples) if trial % 2 == 0 else list(reversed(samples))):
            start = time.process_time_ns()
            if name == "reference":
                actual = [core.search(*query, 20) for query in QUERIES]
            else:
                actual = [compact.search(root, *query, 20) for query in QUERIES]
            elapsed = time.process_time_ns() - start
            if actual != expected:
                raise ValueError(f"Ordered result mismatch in {name}")
            samples[name].append(elapsed)
    ratios = [a/b for a, b in zip(samples["compact"], samples["reference"], strict=True)]
    return dict(queries=QUERIES, hits=[len(rows) for rows in expected], batch_cpu_ns=samples,
                median_cpu_ratio=statistics.median(ratios), ratio_range=[min(ratios), max(ratios)])


def run(root: Path, rows: int = compact.ROWS, keys: int = compact.CHUNK) -> dict[str, object]:
    root.mkdir(exist_ok=True)
    reports = [qualify(root, family, rows, keys) for family in core.FAMILIES]
    timings = trials(root)
    return dict(families=reports, search=timings, rows_per_display=rows,
                keys_per_chunk=keys, max_dictionary_bytes=compact.DICT_SIZE,
                zstd=compact.zstd.zstd_version, python=platform.python_version(),
                platform=platform.platform(), sqlite=sqlite3.sqlite_version,
                free_bytes=shutil.disk_usage(root).free, reserve=core.RESERVE,
                stage_and_vacuum=2 * core.SEGMENT_LIMIT,
                peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
                * (1 if sys.platform == "darwin" else 1024))


if __name__ == "__main__":
    results = [run(ROOT)]
    for size in (64, 128):
        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            results.append(run(Path(directory), size, size * 4))
    print(json.dumps(results, indent=2))
