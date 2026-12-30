"""Stream-download and qualify the full February 2026 metadata catalog."""

from collections.abc import Callable, Generator
from contextlib import closing, contextmanager
import argparse
import fcntl
import http.client
import json
import shutil
import sqlite3
import sys
import time
import typing
import urllib.error
import urllib.request
from pathlib import Path

from catalog_types import json_object, object_fields, text_field
import metadata
import metadata_compact as compact
import metadata_core as core
from native_aa import ReadableBytes

ROOT = Path(__file__).resolve().parent
CATALOG = ROOT / "metadata-full"
PROJECTION = ROOT / "benchmarks" / "metadata-strata.json"
RAW_REVISION = "b0c1c658522ef714c50dab83e27ccd2ea2df8df3"
RAW_BASE = (
    "https://huggingface.co/datasets/maurienne-ai/"
    "annas_archive_index_2026-02-08_raw/resolve/"
    + RAW_REVISION + "/data"
)
RESERVE = core.RESERVE
SCRATCH_LIMIT = 8 << 30
BYTE_LOG_INTERVAL = 1 << 30
ROW_LOG_INTERVAL = 5_000_000
RETRY_DELAYS = (5, 15)


def _shard(part: metadata.Partition) -> int:
    return int(part["name"].removesuffix(".json.gz").split("__")[1])


def _int_field(record: dict[str, object], key: str) -> int:
    value = record[key]
    if type(value) is not int:
        raise TypeError(f"{key} must be an integer")
    return value


def ordered_partitions() -> list[metadata.Partition]:
    parts = metadata.snapshot()["partitions"]
    seen: set[tuple[str, int]] = set()
    for part in parts:
        key = (part["collection"], _shard(part))
        if key in seen:
            raise ValueError("Duplicate metadata partition")
        seen.add(key)
    return sorted(parts, key=lambda part: (metadata.FAMILIES.index(part["collection"]), _shard(part)))


def partition_prefix(part: metadata.Partition) -> core.Prefix:
    return core.Prefix(part["collection"], _shard(part), part["sha256"], part["rows"])


def segment_path(root: Path, part: metadata.Partition) -> Path:
    return root / (part["name"].removesuffix(".json.gz") + ".db")


def source_url(part: metadata.Partition) -> str:
    return f"{RAW_BASE}/{part['collection']}/{part['name']}"


def projections(path: Path = PROJECTION) -> dict[tuple[str, int], int]:
    raw = json_object(path.read_bytes())
    samples = raw.get("samples")
    if not isinstance(samples, list):
        raise ValueError("Projection receipt lacks samples")
    expected = {(part["collection"], _shard(part)): part["rows"] for part in ordered_partitions()}
    result: dict[tuple[str, int], int] = {}
    for item in samples:
        if not isinstance(item, dict):
            raise TypeError("Projection sample must be an object")
        fields = object_fields(item)
        family = text_field(fields, "family")
        shard = _int_field(fields, "shard")
        rows = _int_field(fields, "expected")
        logical = _int_field(fields, "compact_bytes")
        allocated = _int_field(fields, "allocated_bytes")
        key = (family, shard)
        if key not in expected or expected[key] != rows or logical <= 0 or allocated <= 0:
            raise ValueError("Projection sample does not match the pinned snapshot")
        result[key] = (max(logical, allocated) * rows + core.PREFIX_ROWS - 1) // core.PREFIX_ROWS
    if set(result) != set(expected):
        raise ValueError("Projection receipt does not cover every metadata shard")
    return result


def status(root: Path = CATALOG) -> dict[str, object]:
    partitions = ordered_partitions()
    projected = projections()
    families: dict[str, dict[str, int]] = {
        family: dict(expected_rows=0, installed_rows=0, installed_shards=0, missing_shards=0,
                     installed_bytes=0, projected_remaining_bytes=0)
        for family in metadata.FAMILIES
    }
    missing: list[str] = []
    installed_bytes = 0
    installed_rows = 0
    remaining = 0
    for part in partitions:
        family = part["collection"]
        key = (family, _shard(part))
        summary = families[family]
        summary["expected_rows"] += part["rows"]
        path = segment_path(root, part)
        if path.is_file():
            prefix = partition_prefix(part)
            try:
                with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
                    compact.header(db, prefix)
            except (OSError, sqlite3.Error, ValueError) as exc:
                raise ValueError(f"Invalid full metadata segment {path.name}: {exc}") from exc
            stat = path.stat()
            size = max(stat.st_size, stat.st_blocks * 512)
            summary["installed_rows"] += part["rows"]
            summary["installed_shards"] += 1
            summary["installed_bytes"] += size
            installed_bytes += size
            installed_rows += part["rows"]
        elif path.exists():
            raise ValueError(f"Metadata segment path is not a file: {path}")
        else:
            summary["missing_shards"] += 1
            projection = projected[key]
            summary["projected_remaining_bytes"] += projection
            remaining += projection
            missing.append(part["name"])
    free = shutil.disk_usage(root if root.exists() else root.parent).free
    required = remaining + RESERVE + SCRATCH_LIMIT
    expected_rows = sum(part["rows"] for part in partitions)
    return dict(
        snapshot=metadata.snapshot()["snapshot"],
        profile="core-compact-v3",
        root=str(root),
        families=families,
        installed_shards=len(partitions) - len(missing),
        missing_shards=missing,
        expected_rows=expected_rows,
        installed_rows=installed_rows,
        installed_bytes=installed_bytes,
        projected_remaining_bytes=remaining,
        free_bytes=free,
        reserve_bytes=RESERVE,
        scratch_bytes=SCRATCH_LIMIT,
        required_bytes=required,
        headroom_bytes=free - required,
        fits=required <= free,
        complete=not missing,
        next_shard=missing[0] if missing else None,
    )


class _ProgressReader:
    def __init__(self, stream: ReadableBytes, total: int, interval: int,
                 callback: Callable[[int, int], None] | None) -> None:
        self.stream = stream
        self.total = total
        self.interval = interval
        self.callback = callback
        self.bytes = 0
        self.reported = 0

    def read(self, size: int, /) -> bytes:
        if size < 0:
            raise ValueError("Unbounded read is not supported")
        chunk = self.stream.read(size)
        self.bytes += len(chunk)
        if self.callback is not None and self.bytes - self.reported >= self.interval:
            self.reported = self.bytes
            self.callback(self.bytes, self.total)
        return chunk


@contextmanager
def open_source(part: metadata.Partition, inputs: Path | None,
                timeout: int) -> Generator[ReadableBytes, None, None]:
    if inputs is not None:
        path = inputs / part["name"]
        if not path.is_file():
            path = inputs / part["collection"] / part["name"]
        if not path.is_file():
            raise ValueError(f"Missing local metadata input {part['name']} in {inputs}")
        with path.open("rb") as stream:
            yield stream
        return
    request = urllib.request.Request(
        source_url(part),
        headers={"User-Agent": "swarmholler-metadata/1", "Accept-Encoding": "identity"},
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        length = response.headers.get("Content-Length")
        if length is not None and int(length) != part["bytes"]:
            raise ValueError(
                f"Unexpected Content-Length for {part['name']}: {length} != {part['bytes']}"
            )
        yield typing.cast(ReadableBytes, response)


def download_shard(part: metadata.Partition, root: Path = CATALOG, inputs: Path | None = None,
                   *, timeout: int = 120, max_segment_bytes: int | None = None,
                   row_progress: Callable[[int], None] | None = None,
                   byte_progress: Callable[[int, int], None] | None = None) -> int:
    prefix = partition_prefix(part)
    destination = segment_path(root, part)
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists():
        with closing(sqlite3.connect(destination.as_uri() + "?mode=ro", uri=True)) as db:
            compact.verify_segment(db, prefix)
        return 0
    key = (part["collection"], _shard(part))
    projected = projections()[key]
    free = shutil.disk_usage(root).free
    minimum_free = RESERVE + SCRATCH_LIMIT
    available = free - minimum_free
    if available <= 0:
        raise OSError("Insufficient free space above metadata reserve and scratch allowance")
    default_cap = projected * 2 + (256 << 20)
    cap = default_cap if max_segment_bytes is None else max_segment_bytes
    if cap <= 0:
        raise ValueError("Segment byte limit must be positive")
    cap = min(cap, available)
    with open_source(part, inputs, timeout) as source:
        stream = _ProgressReader(source, part["bytes"], BYTE_LOG_INTERVAL, byte_progress)
        return compact.import_stream(
            stream, prefix, destination, max_db_bytes=cap, min_free_bytes=minimum_free,
            scratch_limit=SCRATCH_LIMIT, progress=row_progress,
        )


def _default_log(message: str) -> None:
    print(message, file=sys.stderr, flush=True)


def _clear_staging(root: Path) -> None:
    for path in root.glob(".*.build-*"):
        if path.is_dir():
            shutil.rmtree(path)


def _retryable(error: BaseException) -> bool:
    return isinstance(error, (urllib.error.URLError, TimeoutError, ConnectionError,
                              http.client.HTTPException, EOFError))


def download(*, root: Path = CATALOG, inputs: Path | None = None,
             limit: int | None = None, family: str | None = None, shard: int | None = None,
             timeout: int = 120, max_segment_bytes: int | None = None,
             log: Callable[[str], None] | None = _default_log) -> list[str]:
    if limit is not None and limit < 1:
        raise ValueError("Limit must be positive")
    if family is not None and family not in metadata.FAMILIES:
        raise ValueError("Unknown metadata family")
    if shard is not None and not 0 <= shard < 12:
        raise ValueError("Metadata shard must be between 0 and 11")
    if timeout < 1:
        raise ValueError("Timeout must be positive")
    root.mkdir(parents=True, exist_ok=True)
    with (root / ".sync.lock").open("a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        _clear_staging(root)
        completed: list[str] = []
        for part in ordered_partitions():
            if family is not None and part["collection"] != family:
                continue
            if shard is not None and _shard(part) != shard:
                continue
            destination = segment_path(root, part)
            if destination.exists():
                prefix = partition_prefix(part)
                with closing(sqlite3.connect(destination.as_uri() + "?mode=ro", uri=True)) as db:
                    compact.header(db, prefix)
                continue
            report = status(root)
            if not report["fits"]:
                raise OSError(
                    f"Paused before {part['name']}: need {report['required_bytes']} bytes "
                    f"free including reserve and scratch, have {report['free_bytes']}"
                )
            if log is not None:
                log(f"Preparing {part['name']}")
            last_rows = 0

            def row_progress(count: int, name: str = part["name"]) -> None:
                nonlocal last_rows
                if log is not None and count - last_rows >= ROW_LOG_INTERVAL:
                    last_rows = count
                    log(f"{name}: {count:,} rows")

            def byte_progress(done: int, total: int, name: str = part["name"]) -> None:
                if log is not None:
                    log(f"{name}: {done / 2**30:.1f}/{total / 2**30:.1f} GiB downloaded")

            attempts = 1 if inputs is not None else len(RETRY_DELAYS) + 1
            count = 0
            for attempt in range(attempts):
                try:
                    count = download_shard(
                        part, root, inputs, timeout=timeout,
                        max_segment_bytes=max_segment_bytes,
                        row_progress=row_progress, byte_progress=byte_progress,
                    )
                    break
                except (OSError, ValueError, EOFError, sqlite3.Error) as exc:
                    if attempt + 1 >= attempts or not _retryable(exc):
                        raise
                    delay = RETRY_DELAYS[attempt]
                    if log is not None:
                        log(f"Retrying {part['name']} in {delay}s after {type(exc).__name__}")
                    time.sleep(delay)
            if count:
                completed.append(part["name"])
                if log is not None:
                    log(f"Published {part['name']} ({count:,} rows)")
            if limit is not None and len(completed) >= limit:
                break
        return completed


def segments(root: Path = CATALOG) -> list[tuple[Path, core.Prefix]]:
    result: list[tuple[Path, core.Prefix]] = []
    for part in ordered_partitions():
        path = segment_path(root, part)
        if path.is_file():
            result.append((path, partition_prefix(part)))
    return result


def search(q: str = "", title: str = "", author: str = "", offset: int = 0, limit: int = 40,
           *, root: Path = CATALOG) -> list[dict[str, object]]:
    installed = segments(root)
    if not installed:
        raise ValueError("No full metadata segments installed")
    return compact.search_segments(installed, q, title, author, offset, limit)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    for name in ("status", "check-space"):
        action = actions.add_parser(name)
        action.add_argument("--root", type=Path, default=CATALOG)
    download_action = actions.add_parser("download")
    download_action.add_argument("--root", type=Path, default=CATALOG)
    download_action.add_argument("--inputs", type=Path)
    download_action.add_argument("--limit", type=int)
    download_action.add_argument("--family", choices=metadata.FAMILIES)
    download_action.add_argument("--shard", type=int)
    download_action.add_argument("--timeout", type=int, default=120)
    download_action.add_argument("--max-segment-bytes", type=int)
    search_action = actions.add_parser("search")
    search_action.add_argument("terms", nargs="*")
    search_action.add_argument("--title", default="")
    search_action.add_argument("--author", default="")
    search_action.add_argument("--offset", type=int, default=0)
    search_action.add_argument("--limit", type=int, default=40)
    search_action.add_argument("--root", type=Path, default=CATALOG)
    args = parser.parse_args()
    try:
        if args.action in ("status", "check-space"):
            report = status(args.root)
            print(json.dumps(report, indent=2))
            if args.action == "check-space":
                raise SystemExit(int(not report["fits"]))
        elif args.action == "download":
            completed = download(root=args.root, inputs=args.inputs, limit=args.limit,
                                 family=args.family, shard=args.shard, timeout=args.timeout,
                                 max_segment_bytes=args.max_segment_bytes)
            print(json.dumps({"completed": completed}, indent=2))
        else:
            rows = search(" ".join(args.terms), args.title, args.author, args.offset,
                          args.limit, root=args.root)
            print(json.dumps(rows, ensure_ascii=False, indent=2))
    except (OSError, ValueError, EOFError, sqlite3.Error) as exc:
        parser.exit(1, f"{parser.prog}: {exc}\n")
