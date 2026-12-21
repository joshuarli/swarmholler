"""Qualify deterministic synthetic gzip through the public stdin import path."""
import argparse
from collections.abc import Mapping
import gzip
import json
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import time
import zlib

import bench_native as bench
from catalog_types import json_object, object_fields


def produce(rows: int) -> None:
    with gzip.GzipFile(filename="", fileobj=sys.stdout.buffer, mode="wb", mtime=0, compresslevel=3) as stream:
        for row in bench.fixture_rows(rows):
            stream.write((json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n").encode())


def run(args: argparse.Namespace, reference: Mapping[str, object]) -> dict[str, object]:
    root = args.workspace.resolve(strict=True)
    if shutil.disk_usage(root).free < args.max_db_bytes:
        raise ValueError("workspace has less free space than the database budget")
    fixture = object_fields(reference["fixture"])
    reference_db = object_fields(reference["database"])
    rows = fixture["rows"]
    digest = fixture["gzip_sha256"]
    if (not isinstance(rows, int) or rows < len(bench.ANCHORS) + 1
            or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)):
        raise ValueError("not a compatible synthetic fixture reference")
    started = time.perf_counter()
    with tempfile.TemporaryDirectory(dir=root, prefix="swarm-stream-") as d:
        folder = Path(d)
        peak_logical = 0
        peak_allocated = 0
        db = folder / "native_aa.db"
        consumer = [sys.executable, "-B", str(Path(__file__).with_name("native_aa.py")),
                    "import-stream", "aarecords__0.json.gz", "--database", str(db),
                    "--sha256", digest, "--max-db-bytes", str(args.max_db_bytes)]
        with subprocess.Popen([sys.executable, "-B", str(Path(__file__).resolve()), "_produce", str(rows)],
                              stdout=subprocess.PIPE) as producer:
            pipe = producer.stdout
            if pipe is None:
                raise RuntimeError("Missing synthetic producer pipe")
            with subprocess.Popen(consumer, stdin=pipe, stdout=subprocess.PIPE, text=True) as importer:
                pipe.close()
                try:
                    while True:
                        logical, allocated = bench.allocations(folder)
                        peak_logical = max(peak_logical, logical)
                        peak_allocated = max(peak_allocated, allocated)
                        if importer.poll() is not None:
                            break
                        time.sleep(.01)
                    transcript, _ = importer.communicate()
                    if importer.returncode or producer.wait(timeout=5):
                        raise RuntimeError("offline stdin producer or importer failed")
                finally:
                    for proc in (importer, producer):
                        if proc.poll() is None:
                            proc.terminate()
                            try:
                                proc.wait(timeout=5)
                            except subprocess.TimeoutExpired:
                                proc.kill()
                                proc.wait()
        if list(folder.iterdir()) != [db]:
            raise ValueError("unexpected file staged during streaming publication")
        database = bench.database_stats(db)
        inventory = database["inventory"]
        if (database["records"] != reference_db["records"]
                or not isinstance(inventory, tuple) or not inventory or inventory[0] != digest):
            raise ValueError("streamed database does not reconcile to reference rows/digest")
        elapsed = time.perf_counter()-started
        hits = bench.query(folder, args.repeats, rows)
        return dict(
            schema=1, source_revision=args.source_revision, fixture=fixture,
            platform=platform.platform(), python=sys.version, zlib=zlib.ZLIB_RUNTIME_VERSION,
            database=database, search=hits, importer_stdout=transcript.strip(),
            peak_logical_bytes=peak_logical, peak_allocated_bytes=peak_allocated,
            local_compressed_staging_bytes=0,
            elapsed_including_synthetic_producer_s=elapsed, max_db_bytes=args.max_db_bytes,
            notes="No compressed input file was created; counts only sampled regular files, not kernel pipe buffers, external source storage, or filesystem metadata.",
        )


def main() -> None:
    if len(sys.argv) == 3 and sys.argv[1] == "_produce":
        produce(int(sys.argv[2]))
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--workspace", type=Path, default=Path(tempfile.gettempdir()))
    parser.add_argument("--source-revision", required=True)
    parser.add_argument("--max-db-bytes", type=int, default=2**29)
    parser.add_argument("--repeats", type=int, default=20)
    args = parser.parse_args()
    if args.repeats < 1 or args.max_db_bytes < 1 or args.output.exists():
        parser.error("positive repeats and database limit and new output required")
    reference = json_object(args.reference.read_text())
    value = run(args, reference)
    with args.output.open("x") as sink:
        json.dump(value, sink, indent=2, sort_keys=True)
        sink.write("\n")


if __name__ == "__main__":
    main()
