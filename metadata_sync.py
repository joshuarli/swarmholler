"""Stream-download and qualify the full February 2026 metadata catalog."""

from collections import deque
from collections.abc import Callable, Generator
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass
from enum import Enum
import argparse
import fcntl
import hashlib
import http.client
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from stat import S_ISREG
from typing import IO, Protocol, cast

from catalog_types import json_object, object_fields, text_field
import metadata
import metadata_compact as compact
import metadata_core as core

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
STAGE_DIR = ".downloads"
DOWNLOAD_CHUNK = 1 << 20
BYTE_LOG_INTERVAL = 1 << 30
ROW_LOG_INTERVAL = 5_000_000
RETRY_BASE_DELAY = 5
RETRY_MAX_DELAY = 60
POLL_INTERVAL = 0.5
SAFETY_MARGIN = 2 << 30
PROJECTION_BUFFER = 0.02


def _worker_count(value: str) -> int:
    try:
        count = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be an integer") from exc
    if not 1 <= count <= 64:
        raise argparse.ArgumentTypeError("must be between 1 and 64")
    return count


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


def staging_path(root: Path, part: metadata.Partition) -> Path:
    return root / STAGE_DIR / (part["name"] + ".part")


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


def _projection_scale(root: Path, projected: dict[tuple[str, int], int]) -> float:
    actual = 0
    forecast = 0
    for part in ordered_partitions():
        path = segment_path(root, part)
        try:
            info = path.stat()
        except FileNotFoundError:
            continue
        if not S_ISREG(info.st_mode):
            continue
        actual += max(info.st_size, info.st_blocks * 512)
        forecast += projected[(part["collection"], _shard(part))]
    if forecast == 0:
        return 1.0
    return min(1.0, actual / forecast + PROJECTION_BUFFER)


def status(root: Path = CATALOG) -> dict[str, object]:
    partitions = ordered_partitions()
    projected = projections()
    families: dict[str, dict[str, int]] = {
        family: dict(expected_rows=0, installed_rows=0, installed_shards=0, missing_shards=0,
                     installed_bytes=0, projected_remaining_bytes=0)
        for family in metadata.FAMILIES
    }
    missing: list[str] = []
    missing_staged: list[tuple[metadata.Partition, int]] = []
    installed_bytes = 0
    installed_rows = 0
    remaining = 0
    staged_bytes = 0
    for part in partitions:
        family = part["collection"]
        key = (family, _shard(part))
        summary = families[family]
        summary["expected_rows"] += part["rows"]
        path = segment_path(root, part)
        stage = staging_path(root, part)
        staged = min(stage.stat().st_size, part["bytes"]) if stage.is_file() else 0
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
            missing_staged.append((part, staged))
            staged_bytes += staged
    staging = max((part["bytes"] - staged for part, staged in missing_staged), default=0)
    free = shutil.disk_usage(root if root.exists() else root.parent).free
    required = remaining + RESERVE + SCRATCH_LIMIT + staging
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
        staged_bytes=staged_bytes,
        staging_bytes=staging,
        free_bytes=free,
        reserve_bytes=RESERVE,
        scratch_bytes=SCRATCH_LIMIT,
        required_bytes=required,
        headroom_bytes=free - required,
        fits=required <= free,
        complete=not missing,
        next_shard=missing[0] if missing else None,
    )


def _file_sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _parse_content_range(value: str) -> tuple[int, int, int]:
    unit, _, spec = value.strip().partition(" ")
    if unit != "bytes":
        raise ValueError("Unsupported Content-Range unit")
    span, sep, total_text = spec.partition("/")
    if not sep or not total_text.isdecimal():
        raise ValueError("Invalid Content-Range")
    start_text, dash, end_text = span.partition("-")
    if not dash or not start_text.isdecimal() or not end_text.isdecimal():
        raise ValueError("Invalid Content-Range")
    start, end, total = int(start_text), int(end_text), int(total_text)
    if not 0 <= start <= end < total:
        raise ValueError("Invalid Content-Range")
    return start, end, total



class _RangeUnsupported(Exception):
    pass


class _ResponseHeaders(Protocol):
    def get(self, name: str, default: str | None = None) -> str | None: ...


class _HTTPResponse(Protocol):
    status: int
    headers: _ResponseHeaders

    def read(self, size: int, /) -> bytes: ...

    def close(self) -> None: ...


def _open_response(part: metadata.Partition, offset: int,
                   timeout: int) -> tuple[_HTTPResponse, int]:
    headers = {"User-Agent": "swarmholler-metadata/1", "Accept-Encoding": "identity"}
    if offset:
        headers["Range"] = f"bytes={offset}-"
    request = urllib.request.Request(source_url(part), headers=headers)
    response = cast(_HTTPResponse, urllib.request.urlopen(request, timeout=timeout))
    try:
        status_code = getattr(response, "status", 200)
        if not isinstance(status_code, int):
            raise ValueError(f"Unexpected HTTP status for {part['name']}")
        if offset and status_code == 206:
            raw_range = response.headers.get("Content-Range")
            if raw_range is None:
                raise ValueError(f"Missing Content-Range for {part['name']}")
            start, end, total = _parse_content_range(raw_range)
            if (start, end, total) != (offset, part["bytes"] - 1, part["bytes"]):
                raise ValueError(
                    f"Unexpected Content-Range for {part['name']}: {raw_range}"
                )
            response_offset = offset
        elif status_code == 200:
            response_offset = 0
        else:
            raise ValueError(f"Unexpected HTTP status for {part['name']}: {status_code}")
        length = response.headers.get("Content-Length")
        remaining = part["bytes"] - response_offset
        if length is not None and (not length.isdecimal() or int(length) != remaining):
            raise ValueError(
                f"Unexpected Content-Length for {part['name']}: {length} != {remaining}"
            )
        return response, response_offset
    except BaseException:
        response.close()
        raise


def _retryable(error: BaseException) -> bool:
    if isinstance(error, urllib.error.HTTPError):
        return error.code in (408, 425, 429, 500, 502, 503, 504)
    return isinstance(error, (urllib.error.URLError, TimeoutError, ConnectionError,
                              http.client.HTTPException, EOFError))


class _StagedStream:
    def __init__(self, part: metadata.Partition, path: Path, *, timeout: int,
                 max_retries: int | None,
                 byte_progress: Callable[[int, int], None] | None,
                 log: Callable[[str], None] | None) -> None:
        self.part = part
        self.path = path
        self.timeout = timeout
        self.max_retries = max_retries
        self.byte_progress = byte_progress
        self.log = log
        self.expected = part["bytes"]
        self.position = 0
        self.prefix_end = 0
        self.buffer = b""
        self.buffer_pos = 0
        self.reader: IO[bytes] | None = None
        self.writer: IO[bytes] | None = None
        self.response: _HTTPResponse | None = None
        self.failures = 0
        self.reported = 0
        self.closed = False
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            size = path.stat().st_size if path.exists() else 0
            if size > self.expected:
                path.unlink()
                size = 0
            self.reported = size - (size % BYTE_LOG_INTERVAL)
            if size == self.expected:
                if _file_sha256(path) != part["sha256"]:
                    path.unlink()
                    raise ValueError(
                        f"Downloaded metadata SHA-256 does not match for {part['name']}"
                    )
                self.reader = path.open("rb")
                self.prefix_end = size
                return
            response, response_offset = self._open_with_retry(size)
            self.response = response
            if size and response_offset == 0:
                path.unlink(missing_ok=True)
                size = 0
                self.reported = 0
            if response_offset == 0:
                self.writer = path.open("wb")
            else:
                self.reader = path.open("rb")
                self.writer = path.open("r+b")
                self.writer.seek(size)
                self.prefix_end = size
        except BaseException:
            self.close()
            raise

    def _fail(self, error: BaseException) -> None:
        self.failures += 1
        if self.max_retries is not None and self.failures > self.max_retries:
            raise error
        delay = min(RETRY_MAX_DELAY, RETRY_BASE_DELAY * 2 ** min(self.failures - 1, 4))
        if self.log is not None:
            current = self.path.stat().st_size if self.path.exists() else 0
            self.log(
                f"Retrying {self.part['name']} at {current / 2**30:.1f}/"
                f"{self.expected / 2**30:.1f} GiB in {delay}s after {type(error).__name__}"
            )
        time.sleep(delay)

    def _open_with_retry(self, offset: int) -> tuple[_HTTPResponse, int]:
        while True:
            try:
                return _open_response(self.part, offset, self.timeout)
            except urllib.error.HTTPError as exc:
                if exc.code == 416 and offset:
                    self.path.unlink(missing_ok=True)
                    offset = 0
                    continue
                if not _retryable(exc):
                    raise
                self._fail(exc)
            except (OSError, ValueError, EOFError, http.client.HTTPException) as exc:
                if not _retryable(exc):
                    raise
                self._fail(exc)

    def _reconnect(self, failure: BaseException | None) -> None:
        self._close_response()
        if failure is not None:
            if not _retryable(failure):
                raise failure
            self._fail(failure)
        offset = self.position
        while True:
            try:
                response, response_offset = _open_response(self.part, offset, self.timeout)
            except urllib.error.HTTPError as exc:
                if exc.code == 416:
                    raise _RangeUnsupported(
                        f"Range became unavailable for {self.part['name']}"
                    ) from exc
                if not _retryable(exc):
                    raise
                self._fail(exc)
                continue
            except (OSError, ValueError, EOFError, http.client.HTTPException) as exc:
                if not _retryable(exc):
                    raise
                self._fail(exc)
                continue
            if response_offset != offset:
                response.close()
                raise _RangeUnsupported(f"Server ignored range for {self.part['name']}")
            self.response = response
            if self.writer is not None:
                self.writer.seek(offset)
            return

    def _close_response(self) -> None:
        if self.response is not None:
            response = self.response
            self.response = None
            response.close()

    def _next_network_chunk(self) -> bytes:
        while True:
            if self.position >= self.expected:
                self._close_response()
                return b""
            if self.response is None:
                self._reconnect(None)
            response = self.response
            if response is None:
                raise ValueError("Missing HTTP response")
            try:
                chunk = response.read(DOWNLOAD_CHUNK)
            except (OSError, EOFError, http.client.HTTPException) as exc:
                if not _retryable(exc):
                    raise
                self._reconnect(exc)
                continue
            if not chunk:
                self._reconnect(EOFError(
                    f"Truncated download for {self.part['name']}: "
                    f"{self.position}/{self.expected} bytes"
                ))
                continue
            if self.position + len(chunk) > self.expected:
                raise ValueError(
                    f"Metadata download for {self.part['name']} exceeded {self.expected} bytes"
                )
            if self.writer is None:
                raise ValueError("Missing metadata staging writer")
            self.writer.write(chunk)
            self.writer.flush()
            self.position += len(chunk)
            if (self.byte_progress is not None
                    and self.position - self.reported >= BYTE_LOG_INTERVAL):
                self.reported = self.position - (self.position % BYTE_LOG_INTERVAL)
                self.byte_progress(self.position, self.expected)
            if self.position == self.expected:
                self._close_response()
            return chunk

    def read(self, size: int, /) -> bytes:
        if size < 0:
            raise ValueError("Unbounded read is not supported")
        if size == 0:
            return b""
        if self.reader is not None and self.position < self.prefix_end:
            reader = self.reader
            data = reader.read(min(size, self.prefix_end - self.position))
            if not data:
                raise ValueError("Staged metadata prefix was truncated")
            self.position += len(data)
            if self.position == self.prefix_end:
                reader.close()
                self.reader = None
            return data
        if self.buffer_pos >= len(self.buffer):
            chunk = self._next_network_chunk()
            if not chunk:
                return b""
            self.buffer = chunk
            self.buffer_pos = 0
        end = min(len(self.buffer), self.buffer_pos + size)
        data = self.buffer[self.buffer_pos:end]
        self.buffer_pos = end
        return data

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        handles = (self.reader, self.writer)
        response = self.response
        self.reader = None
        self.writer = None
        self.response = None
        with ExitStack() as stack:
            if response is not None:
                stack.callback(response.close)
            for handle in handles:
                if handle is not None:
                    stack.callback(handle.close)

    def __enter__(self) -> "_StagedStream":
        return self

    def __exit__(self, *_args: object) -> None:
        self.close()


def _local_path(part: metadata.Partition, inputs: Path) -> Path:
    path = inputs / part["name"]
    if not path.is_file():
        path = inputs / part["collection"] / part["name"]
    if not path.is_file():
        raise ValueError(f"Missing local metadata input {part['name']} in {inputs}")
    return path


def _segment_cap(part: metadata.Partition, root: Path,
                 max_segment_bytes: int | None, remaining_stage: int = 0) -> int:
    free = shutil.disk_usage(root).free
    minimum_free = RESERVE + SCRATCH_LIMIT
    available = free - remaining_stage - minimum_free
    if available <= 0:
        raise OSError(
            "Insufficient free space above metadata reserve, scratch and download staging allowance"
        )
    if max_segment_bytes is None:
        key = (part["collection"], _shard(part))
        projected = projections()[key]
        cap = projected * 2 + (256 << 20)
    else:
        cap = max_segment_bytes
    if cap <= 0:
        raise ValueError("Segment byte limit must be positive")
    return min(cap, available)


def download_shard(part: metadata.Partition, root: Path = CATALOG, inputs: Path | None = None,
                   *, timeout: int = 120, max_segment_bytes: int | None = None,
                   max_retries: int | None = None,
                   row_progress: Callable[[int], None] | None = None,
                   byte_progress: Callable[[int, int], None] | None = None,
                   log: Callable[[str], None] | None = None) -> int:
    prefix = partition_prefix(part)
    destination = segment_path(root, part)
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists():
        with closing(sqlite3.connect(destination.as_uri() + "?mode=ro", uri=True)) as db:
            compact.verify_segment(db, prefix)
        return 0
    if inputs is not None:
        source_path = _local_path(part, inputs)
        size = source_path.stat().st_size
        if size != part["bytes"]:
            raise ValueError(
                f"Unexpected local metadata size for {part['name']}: {size} != {part['bytes']}"
            )
        cap = _segment_cap(part, root, max_segment_bytes)
        if log is not None:
            log(f"Building {part['name']}")
        with source_path.open("rb") as source:
            return compact.import_stream(
                source, prefix, destination, max_db_bytes=cap,
                min_free_bytes=RESERVE + SCRATCH_LIMIT, scratch_limit=SCRATCH_LIMIT,
                progress=row_progress,
            )
    stage = staging_path(root, part)
    stage.parent.mkdir(parents=True, exist_ok=True)
    existing = stage.stat().st_size if stage.exists() else 0
    if existing > part["bytes"]:
        stage.unlink()
        existing = 0
    if existing == part["bytes"]:
        if _file_sha256(stage) != part["sha256"]:
            stage.unlink()
            raise ValueError(f"Downloaded metadata SHA-256 does not match for {part['name']}")
        cap = _segment_cap(part, root, max_segment_bytes)
        if log is not None:
            log(f"Building {part['name']}")
        with stage.open("rb") as source:
            count = compact.import_stream(
                source, prefix, destination, max_db_bytes=cap,
                min_free_bytes=RESERVE + SCRATCH_LIMIT, scratch_limit=SCRATCH_LIMIT,
                progress=row_progress,
            )
        stage.unlink(missing_ok=True)
        return count
    if log is not None:
        if existing:
            log(
                f"Resuming {part['name']} at {existing / 2**30:.1f}/"
                f"{part['bytes'] / 2**30:.1f} GiB"
            )
        log(f"Building {part['name']}")
    cap = _segment_cap(part, root, max_segment_bytes, part["bytes"] - existing)
    restarts = 0
    while True:
        try:
            with _StagedStream(part, stage, timeout=timeout, max_retries=max_retries,
                               byte_progress=byte_progress, log=log) as stream:
                count = compact.import_stream(
                    stream, prefix, destination, max_db_bytes=cap,
                    min_free_bytes=RESERVE + SCRATCH_LIMIT, scratch_limit=SCRATCH_LIMIT,
                    progress=row_progress,
                )
            break
        except _RangeUnsupported as exc:
            restarts += 1
            if max_retries is not None and restarts > max_retries:
                raise OSError(f"Server refused range resume for {part['name']}") from exc
            delay = min(RETRY_MAX_DELAY, RETRY_BASE_DELAY * 2 ** min(restarts - 1, 4))
            if log is not None:
                log(f"Restarting {part['name']} from zero in {delay}s after range refusal")
            time.sleep(delay)
            stage.unlink(missing_ok=True)
            cap = _segment_cap(part, root, max_segment_bytes, part["bytes"])
    stage.unlink(missing_ok=True)
    return count

def _default_log(message: str) -> None:
    print(f"{time.strftime('%Y-%m-%d %H:%M:%S')} {message}", file=sys.stderr, flush=True)


def _clear_staging(root: Path) -> None:
    for path in root.glob(".*.build-*"):
        if path.is_dir():
            shutil.rmtree(path)


def _progress_callbacks(name: str, log: Callable[[str], None] | None
                        ) -> tuple[Callable[[int], None], Callable[[int, int], None]]:
    last_rows = 0

    def row_progress(count: int) -> None:
        nonlocal last_rows
        if log is not None and count - last_rows >= ROW_LOG_INTERVAL:
            last_rows = count
            log(f"{name}: {count:,} rows")

    def byte_progress(done: int, total: int) -> None:
        if log is not None:
            log(f"{name}: {done / 2**30:.1f}/{total / 2**30:.1f} GiB downloaded")

    return row_progress, byte_progress


@dataclass
class _ActiveWorker:
    part: metadata.Partition
    process: subprocess.Popen[str]


def _stage_size(root: Path, part: metadata.Partition) -> int:
    stage = staging_path(root, part)
    if not stage.exists():
        return 0
    return min(stage.stat().st_size, part["bytes"])


def _part_build_bytes(root: Path, part: metadata.Partition) -> int:
    destination = segment_path(root, part)
    total = 0
    for folder in root.glob(f".{destination.name}.build-*"):
        build_db = folder / "build.db"
        try:
            info = build_db.stat()
        except FileNotFoundError:
            continue
        if S_ISREG(info.st_mode):
            total += max(info.st_size, info.st_blocks * 512)
    return total


def _part_scratch_bytes(root: Path, part: metadata.Partition) -> int:
    destination = segment_path(root, part)
    total = 0
    for folder in root.glob(f".{destination.name}.build-*"):
        for scratch in folder.glob(".compact-runs-*"):
            if not scratch.is_dir():
                continue
            for path in scratch.rglob("*"):
                try:
                    info = path.stat()
                except FileNotFoundError:
                    continue
                if S_ISREG(info.st_mode):
                    total += max(info.st_size, info.st_blocks * 512)
    return total


def _remaining_scratch_bytes(root: Path, active: dict[str, "_ActiveWorker"]) -> int:
    total = 0
    for entry in active.values():
        used = min(_part_scratch_bytes(root, entry.part), SCRATCH_LIMIT)
        total += SCRATCH_LIMIT - used
    return total


def _built_output_bytes(root: Path, active: dict[str, "_ActiveWorker"],
                        scaled: dict[tuple[str, int], int]) -> int:
    total = 0
    for entry in active.values():
        key = (entry.part["collection"], _shard(entry.part))
        destination = segment_path(root, entry.part)
        try:
            info = destination.stat()
        except FileNotFoundError:
            total += min(_part_build_bytes(root, entry.part), scaled[key])
            continue
        if S_ISREG(info.st_mode):
            total += scaled[key]
    return total


def _clear_part_builds(root: Path, part: metadata.Partition,
                       log: Callable[[str], None] | None = None) -> None:
    report = log if log is not None else _default_log
    destination = segment_path(root, part)
    for path in root.glob(f".{destination.name}.build-*"):
        if path.is_dir():
            try:
                shutil.rmtree(path)
            except OSError as exc:
                report(f"Warning: could not remove {path.name}: {exc}")


def _stop_worker(process: subprocess.Popen[str]) -> None:
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
    if process.stdout is not None:
        process.stdout.close()


def _spawn_worker(part: metadata.Partition, root: Path, inputs: Path | None,
                  timeout: int, max_segment_bytes: int | None,
                  max_retries: int | None, logging: bool) -> subprocess.Popen[str]:
    command = [
        sys.executable, str(Path(__file__).resolve()), "__worker",
        "--name", part["name"], "--collection", part["collection"],
        "--rows", str(part["rows"]), "--bytes", str(part["bytes"]),
        "--sha256", part["sha256"], "--parquet-parts", str(part["parquet_parts"]),
        "--root", str(root), "--timeout", str(timeout),
    ]
    if inputs is not None:
        command.extend(["--inputs", str(inputs)])
    if max_segment_bytes is not None:
        command.extend(["--max-segment-bytes", str(max_segment_bytes)])
    if max_retries is not None:
        command.extend(["--max-retries", str(max_retries)])
    if logging:
        command.append("--logging")
    return subprocess.Popen(command, stdout=subprocess.PIPE, text=True, encoding="utf-8")


class _Terminated(BaseException):
    def __init__(self, signum: int) -> None:
        super().__init__(signum)
        self.signum = signum


@contextmanager
def _graceful_signals(*, notice: bool = True) -> Generator[None]:
    handled = (signal.SIGTERM, signal.SIGHUP, signal.SIGINT, signal.SIGQUIT)
    previous = {sig: signal.getsignal(sig) for sig in handled}

    def handler(signum: int, _frame: object) -> None:
        for sig in handled:
            signal.signal(sig, signal.SIG_DFL)
        raise _Terminated(signum)

    for sig in handled:
        signal.signal(sig, handler)
    try:
        yield
    except _Terminated as exc:
        if notice:
            print(
                "interrupted: saved progress is kept; rerun the same command to resume",
                file=sys.stderr, flush=True,
            )
        for sig, disposition in previous.items():
            signal.signal(sig, disposition)
        signal.signal(exc.signum, signal.SIG_DFL)
        os.kill(os.getpid(), exc.signum)
    finally:
        for sig, disposition in previous.items():
            signal.signal(sig, disposition)


class _WorkerErrorKind(Enum):
    VALUE = "value"
    EOF = "eof"
    OTHER = "other"


def _worker_main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="metadata_sync.py __worker", add_help=False)
    parser.add_argument("--name", required=True)
    parser.add_argument("--collection", required=True, choices=metadata.FAMILIES)
    parser.add_argument("--rows", type=int, required=True)
    parser.add_argument("--bytes", type=int, required=True)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--parquet-parts", type=int, required=True)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--inputs", type=Path)
    parser.add_argument("--timeout", type=int, required=True)
    parser.add_argument("--max-segment-bytes", type=int)
    parser.add_argument("--max-retries", type=int)
    parser.add_argument("--logging", action="store_true")
    args = parser.parse_args(argv)
    try:
        part: metadata.Partition = {
            "name": args.name,
            "collection": args.collection,
            "rows": args.rows,
            "bytes": args.bytes,
            "sha256": args.sha256,
            "parquet_parts": args.parquet_parts,
        }
        if min(part["rows"], part["bytes"], part["parquet_parts"]) < 1:
            raise ValueError("Metadata partition counts must be positive")
        _shard(part)
        log = _default_log if args.logging else None
        row_progress, byte_progress = _progress_callbacks(part["name"], log)
        count = download_shard(
            part, args.root, args.inputs, timeout=args.timeout,
            max_segment_bytes=args.max_segment_bytes,
            max_retries=args.max_retries, row_progress=row_progress,
            byte_progress=byte_progress, log=log,
        )
        print(json.dumps({"count": count}), flush=True)
        return 0
    except (OSError, ValueError, TypeError, EOFError, http.client.HTTPException,
            sqlite3.Error) as exc:
        if isinstance(exc, ValueError):
            kind = _WorkerErrorKind.VALUE
        elif isinstance(exc, EOFError):
            kind = _WorkerErrorKind.EOF
        else:
            kind = _WorkerErrorKind.OTHER
        print(json.dumps({
            "error": kind.value,
            "detail": type(exc).__name__,
            "message": str(exc),
        }), flush=True)
        return 1


def _parse_worker_result(
    output: str,
) -> tuple[_WorkerErrorKind | None, str, str, int | None]:
    lines = [line for line in output.splitlines() if line.strip()]
    if not lines:
        return None, "", "", None
    try:
        fields = json_object(lines[-1].encode())
    except (ValueError, TypeError):
        return None, "", "", None
    error = fields.get("error")
    detail = fields.get("detail")
    message = fields.get("message")
    if isinstance(error, str) and isinstance(detail, str) and isinstance(message, str):
        try:
            kind = _WorkerErrorKind(error)
        except ValueError:
            return None, "", "", None
        return kind, detail, message, None
    count = fields.get("count")
    if type(count) is int:
        return None, "", "", count
    return None, "", "", None


def _worker_exception(name: str, kind: _WorkerErrorKind | None, detail: str,
                      message: str, code: int) -> BaseException:
    if kind is _WorkerErrorKind.VALUE:
        return ValueError(f"{name}: {message}")
    if kind is _WorkerErrorKind.EOF:
        return EOFError(f"{name}: {message}")
    if kind is _WorkerErrorKind.OTHER:
        return OSError(f"{name}: {detail}: {message}")
    if message:
        return OSError(f"{name}: {message}")
    return OSError(f"{name}: worker exited with code {code}")


def _launch_requirement(part: metadata.Partition, active: dict[str, _ActiveWorker],
                        root: Path, remaining_projection: int,
                        scaled: dict[tuple[str, int], int]) -> tuple[int, int]:
    free = shutil.disk_usage(root).free
    active_remaining = sum(
        max(0, entry.part["bytes"] - _stage_size(root, entry.part))
        for entry in active.values()
    )
    new_remaining = max(0, part["bytes"] - _stage_size(root, part))
    future_output = max(0, remaining_projection - _built_output_bytes(root, active, scaled))
    required = (future_output + RESERVE + _remaining_scratch_bytes(root, active)
                + SCRATCH_LIMIT + SAFETY_MARGIN + active_remaining + new_remaining)
    return free, required


def _can_launch(part: metadata.Partition, active: dict[str, _ActiveWorker],
                root: Path, remaining_projection: int,
                scaled: dict[tuple[str, int], int]) -> bool:
    free, required = _launch_requirement(
        part, active, root, remaining_projection, scaled,
    )
    return free >= required


def _download_parallel_locked(root: Path, inputs: Path | None, limit: int | None,
                              family: str | None, shard: int | None, timeout: int,
                              max_segment_bytes: int | None, max_retries: int | None,
                              workers: int, log: Callable[[str], None] | None) -> list[str]:
    partitions = ordered_partitions()
    projected = projections()
    pending: deque[metadata.Partition] = deque()
    for part in partitions:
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
        pending.append(part)
        if limit is not None and len(pending) >= limit:
            break
    if not pending:
        return []
    scale = _projection_scale(root, projected)
    scaled = {key: int(value * scale) for key, value in projected.items()}
    remaining_projection = sum(
        scaled[(part["collection"], _shard(part))]
        for part in partitions
        if not segment_path(root, part).exists()
    )
    queue_order = [part["name"] for part in pending]
    active: dict[str, _ActiveWorker] = {}
    completed: set[str] = set()
    try:
        while pending or active:
            changed = False
            for name, entry in list(active.items()):
                code = entry.process.poll()
                if code is None:
                    continue
                output = entry.process.stdout.read() if entry.process.stdout is not None else ""
                if entry.process.stdout is not None:
                    entry.process.stdout.close()
                entry.process.wait()
                del active[name]
                kind, detail, message, count = _parse_worker_result(output)
                if code != 0 or count is None or kind is not None:
                    _clear_part_builds(root, entry.part, log)
                    raise _worker_exception(name, kind, detail, message, code)
                if count:
                    completed.add(name)
                    remaining_projection -= scaled[(entry.part["collection"], _shard(entry.part))]
                    if log is not None:
                        log(f"Published {name} ({count:,} rows)")
                changed = True
            while pending and len(active) < workers:
                part = pending[0]
                if segment_path(root, part).exists():
                    pending.popleft()
                    continue
                if not _can_launch(part, active, root, remaining_projection, scaled):
                    break
                pending.popleft()
                if log is not None:
                    log(f"Preparing {part['name']}")
                process = _spawn_worker(part, root, inputs, timeout, max_segment_bytes,
                                        max_retries, log is not None)
                active[part["name"]] = _ActiveWorker(part, process)
                changed = True
            if not active and pending:
                part = pending[0]
                free, required = _launch_requirement(
                    part, active, root, remaining_projection, scaled,
                )
                raise OSError(
                    f"Paused before {part['name']}: need {required} bytes free including "
                    f"reserve, scratch, staging and safety margin, have {free}"
                )
            if active:
                free = shutil.disk_usage(root).free
                active_remaining = sum(
                    max(0, entry.part["bytes"] - _stage_size(root, entry.part))
                    for entry in active.values()
                )
                future_output = max(
                    0, remaining_projection - _built_output_bytes(root, active, scaled)
                )
                floor = (future_output + RESERVE
                         + _remaining_scratch_bytes(root, active) + SAFETY_MARGIN)
                if free - active_remaining < floor:
                    victim = next(reversed(active.values()))
                    if log is not None:
                        log(f"Pausing {victim.part['name']} due to disk admission")
                    _stop_worker(victim.process)
                    _clear_part_builds(root, victim.part, log)
                    del active[victim.part["name"]]
                    pending.appendleft(victim.part)
                    changed = True
            if (pending or active) and not changed:
                time.sleep(POLL_INTERVAL)
    except BaseException:
        for entry in list(active.values()):
            _stop_worker(entry.process)
            _clear_part_builds(root, entry.part, log)
        raise
    return [name for name in queue_order if name in completed]


def download(*, root: Path = CATALOG, inputs: Path | None = None,
             limit: int | None = None, family: str | None = None, shard: int | None = None,
             timeout: int = 120, max_segment_bytes: int | None = None,
             max_retries: int | None = None, workers: int = 1,
             log: Callable[[str], None] | None = _default_log) -> list[str]:
    if limit is not None and limit < 1:
        raise ValueError("Limit must be positive")
    if family is not None and family not in metadata.FAMILIES:
        raise ValueError("Unknown metadata family")
    if shard is not None and not 0 <= shard < 12:
        raise ValueError("Metadata shard must be between 0 and 11")
    if timeout < 1:
        raise ValueError("Timeout must be positive")
    if max_retries is not None and max_retries < 0:
        raise ValueError("Max retries must be nonnegative")
    if workers < 1 or workers > 64:
        raise ValueError("Workers must be between 1 and 64")
    root.mkdir(parents=True, exist_ok=True)
    with (root / ".sync.lock").open("a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        _clear_staging(root)
        if workers > 1:
            return _download_parallel_locked(
                root, inputs, limit, family, shard, timeout, max_segment_bytes,
                max_retries, workers, log,
            )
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
                    f"free including reserve, scratch and staging, have {report['free_bytes']}"
                )
            if log is not None:
                log(f"Preparing {part['name']}")
            row_progress, byte_progress = _progress_callbacks(part["name"], log)
            count = download_shard(
                part, root, inputs, timeout=timeout,
                max_segment_bytes=max_segment_bytes, max_retries=max_retries,
                row_progress=row_progress, byte_progress=byte_progress, log=log,
            )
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
    if len(sys.argv) >= 2 and sys.argv[1] == "__worker":
        with _graceful_signals(notice=False):
            worker_code = _worker_main(sys.argv[2:])
        raise SystemExit(worker_code)
    interrupt_help = (
        "The first Ctrl-C or SIGTERM stops cleanly and keeps resumable staging; "
        "a second signal forces exit. The process dies by the signal (130 for SIGINT)."
    )
    parser = argparse.ArgumentParser(description=__doc__, epilog=interrupt_help)
    actions = parser.add_subparsers(dest="action", required=True)
    for name in ("status", "check-space"):
        action = actions.add_parser(name)
        action.add_argument("--root", type=Path, default=CATALOG)
    download_action = actions.add_parser("download", epilog=interrupt_help)
    download_action.add_argument("--root", type=Path, default=CATALOG)
    download_action.add_argument("--inputs", type=Path)
    download_action.add_argument("--limit", type=int)
    download_action.add_argument("--family", choices=metadata.FAMILIES)
    download_action.add_argument("--shard", type=int)
    download_action.add_argument("--timeout", type=int, default=120)
    download_action.add_argument("--max-segment-bytes", type=int)
    download_action.add_argument("--max-retries", type=int)
    download_action.add_argument(
        "--workers", type=_worker_count, default=1,
        help="Concurrent shard workers allowed by disk admission (default: 1)",
    )
    search_action = actions.add_parser("search")
    search_action.add_argument("terms", nargs="*")
    search_action.add_argument("--title", default="")
    search_action.add_argument("--author", default="")
    search_action.add_argument("--offset", type=int, default=0)
    search_action.add_argument("--limit", type=int, default=40)
    search_action.add_argument("--root", type=Path, default=CATALOG)
    args = parser.parse_args()
    try:
        with _graceful_signals():
            if args.action in ("status", "check-space"):
                report = status(args.root)
                print(json.dumps(report, indent=2))
                if args.action == "check-space":
                    raise SystemExit(int(not report["fits"]))
            elif args.action == "download":
                completed = download(root=args.root, inputs=args.inputs, limit=args.limit,
                                     family=args.family, shard=args.shard, timeout=args.timeout,
                                     max_segment_bytes=args.max_segment_bytes,
                                     max_retries=args.max_retries, workers=args.workers)
                print(json.dumps({"completed": completed}, indent=2))
            else:
                rows = search(" ".join(args.terms), args.title, args.author, args.offset,
                              args.limit, root=args.root)
                print(json.dumps(rows, ensure_ascii=False, indent=2))
    except (OSError, ValueError, EOFError, http.client.HTTPException,
            sqlite3.Error) as exc:
        parser.exit(1, f"{parser.prog}: {exc}\n")
