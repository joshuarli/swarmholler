import errno
import json
from pathlib import Path
from importlib.machinery import SourceFileLoader
from importlib.util import module_from_spec, spec_from_loader
loader = SourceFileLoader("spike", "benchmarks/display-query-spike.py")
spec = spec_from_loader(loader.name, loader)
if spec is None:
    raise RuntimeError("could not load the compact benchmark")
spike = module_from_spec(spec)
loader.exec_module(spike)
work = Path("/tmp")
target = work / "catalog"
if spike.shutil.disk_usage(work).total != 8 * 1024**2 or any(work.iterdir()):
    raise RuntimeError("requires a new disposable 8 MiB tmpfs")
def ingest(stream):
    reference = json.loads(Path("benchmarks/display-query-end-to-end.json").read_text())
    fixture = reference["forward"]["fixture"]
    return spike.build_direct(stream, target, fixture["gzip_sha256"], 128*1024**2, 64*1024**2)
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

