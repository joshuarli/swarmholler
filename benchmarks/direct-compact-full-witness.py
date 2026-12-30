import errno
import json
from pathlib import Path
from importlib import import_module
from typing import IO

spike = import_module("display-query-spike")
work = Path("/tmp")
target = work / "catalog"
if spike.shutil.disk_usage(work).total != 8 * 1024**2 or any(work.iterdir()):
    raise RuntimeError("requires a new disposable 8 MiB tmpfs")
def ingest(stream: IO[bytes]) -> int:
    reference = json.loads(Path("benchmarks/display-query-end-to-end.json").read_text())
    fixture = reference["forward"]["fixture"]
    accepted = spike.build_direct(stream, target, fixture["gzip_sha256"], 128*1024**2, 64*1024**2)
    if not isinstance(accepted, int):
        raise RuntimeError("compact build did not return a record count")
    return accepted
try:
    spike.checked_producer(250_000, ingest)
except OSError as error:
    if error.errno not in (None, errno.ENOSPC) or "full" not in str(error).lower() and error.errno is None:
        raise
    if target.exists() or list(work.iterdir()):
        raise AssertionError("disk-full failure published files or left staging") from error
    print("8 MiB tmpfs: exhausted and removed staging with no publication:", type(error).__name__, str(error))
else:
    raise AssertionError("compact writer unexpectedly fit on 8 MiB tmpfs")

