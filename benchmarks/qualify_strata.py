"""Recheck the balanced layout across all 36 pinned shard prefixes."""

from contextlib import closing
import json
from pathlib import Path
import platform
import resource
import shutil
import sqlite3
import sys

from benchmarks import compact_metadata as compact
from benchmarks.qualify_compact import QUERIES, digest
from catalog_types import json_object, text_field
import metadata_core as core
from metadata import Partition, snapshot
from native_aa import publish_database

INPUT = core.ROOT / ".work" / "tmp"
ROOT = INPUT / "strata"
PINS = Path(__file__).with_name("strata_source.json")


def paths(prefix: core.Prefix) -> tuple[Path, Path]:
    if not prefix.shard:
        return core.segment(prefix.family), core.ROOT / "metadata-compact-v2" / (prefix.family + ".db")
    return ROOT / (prefix.key + ".db"), ROOT / (prefix.key + ".compact.db")


def measure(part: Partition, prefix: core.Prefix) -> dict[str, object]:
    reference, candidate = paths(prefix)
    path = (ROOT if prefix.shard else INPUT) / (prefix.key + ".prefix")
    if prefix.shard:
        core.install_prefix(path, prefix, reference)
    with closing(sqlite3.connect(reference.as_uri() + "?mode=ro", uri=True)) as src:
        if not prefix.shard:
            core.verify(src, prefix)

        def build(db: sqlite3.Connection) -> int:
            compact.build(src, db, prefix)
            return compact.verify(src, db, prefix)["display"]

        if not candidate.exists():
            publish_database(candidate, core.SEGMENT_LIMIT, core.RESERVE + core.SEGMENT_LIMIT, build)
        with closing(sqlite3.connect(candidate.as_uri() + "?mode=ro", uri=True)) as db:
            counts = compact.verify(src, db, prefix)
            rows, dictionary = compact.header(db, prefix)
            if rows != compact.ROWS:
                raise ValueError(f"Unexpected display block size for {prefix.key}")
            batch: list[bytes] = []
            for row in core.records(path, prefix):
                number, local = divmod(row.origin.line - 1, rows)
                if local == 0:
                    batch = compact.display(db, dictionary, number)
                if compact.expand(row.origin, batch[local]) != row:
                    raise ValueError(f"Raw mismatch at {row.origin}")
            text, exact = (db.execute("SELECT sum(length(data)) FROM chunks WHERE bits=?",
                                     (bits,)).fetchone()[0] for bits in (2, 3))
            display = db.execute("SELECT sum(length(data)) FROM display").fetchone()[0] + len(dictionary)
    stat = candidate.stat()
    allocated = stat.st_blocks * 512
    remaining = part["rows"] - (core.PREFIX_ROWS if prefix.shard == 0 else 0)
    projected = (max(stat.st_size, allocated) * remaining + core.PREFIX_ROWS - 1) // core.PREFIX_ROWS
    return dict(family=prefix.family, shard=prefix.shard, expected=part["rows"], verified=counts,
                prefix_sha256=prefix.sha256,
                raw_prefix_bytes=path.stat().st_size, reference_bytes=reference.stat().st_size,
                compact_bytes=stat.st_size, allocated_bytes=allocated, text=text, exact=exact,
                display=display, sha256=digest(candidate), projected_remaining_bytes=projected)


def prefixes() -> list[tuple[Partition, core.Prefix]]:
    pins = json_object(PINS.read_bytes())
    samples = []
    for part in snapshot()["partitions"]:
        family = part["collection"]
        shard = int(part["name"].removesuffix(".json.gz").split("__")[1])
        prefix = (core.Prefix(family, shard, text_field(pins, f"{family}__{shard}"))
                  if shard else core.pinned(family))
        samples.append((part, prefix))
    return samples


def main() -> None:
    samples = prefixes()
    measurements = []
    for part, prefix in samples:
        print(prefix.key, file=sys.stderr, flush=True)
        measurements.append(measure(part, prefix))
    refs = [(paths(p)[0], p) for _, p in samples]
    candidates = [(paths(p)[1], p) for _, p in samples]
    queries = [*QUERIES, ("the", "", "", 5000), ("a*", "", "", 10000)]
    hits = []
    for query in queries:
        expected = core.search_segments(refs, *query, 20)
        actual = compact.search_segments(candidates, *query, 20)
        if actual != expected:
            raise ValueError(f"Search mismatch for {query}")
        hits.append(len(actual))
    print(json.dumps(dict(samples=measurements, queries=queries, hits=hits,
                          python=platform.python_version(), platform=platform.platform(),
                          sqlite=sqlite3.sqlite_version, zstd=compact.zstd.zstd_version,
                          rows_per_display=compact.ROWS, keys_per_chunk=compact.CHUNK,
                          free_bytes=shutil.disk_usage(ROOT).free,
                          peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
                          * (1 if sys.platform == "darwin" else 1024)), indent=2))


if __name__ == "__main__":
    main()
