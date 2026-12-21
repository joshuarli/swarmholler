import concurrent.futures
import hashlib
import json
import shutil
import subprocess
from pathlib import Path
from typing import TypedDict

meta = json.loads(Path("source.json").read_text())
files = [f for f in meta["siblings"] if f["rfilename"].endswith(".parquet")]


class FileDigest(TypedDict):
    sha256: str


class CatalogInput(TypedDict):
    rfilename: str
    lfs: FileDigest


def fetch(f: CatalogInput) -> None:
    name = f["rfilename"]
    path = Path(name)
    path.parent.mkdir(exist_ok=True)
    tmp = path.with_suffix(".part")
    if not path.exists():
        if shutil.disk_usage(".").free < 6 * 1024**3:
            raise RuntimeError("Low disk space")
        url = f"https://huggingface.co/datasets/P1ayer-1/annas-archive-index/resolve/{meta['sha']}/{name}"
        subprocess.run(
            ["curl", "-fsSL", "--retry", "3", "--max-time", "420", "-o", tmp, url],
            check=True,
        )
    with (path if path.exists() else tmp).open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != f["lfs"]["sha256"]:
            raise ValueError(name)
    if not path.exists():
        tmp.rename(path)
    print("verified", name, flush=True)


if __name__ == "__main__":
    pg = Path("gutenberg.csv.gz")
    if not pg.exists():
        subprocess.run(
            [
                "curl",
                "-fsSL",
                "--retry",
                "3",
                "-o",
                "gutenberg.part",
                "https://www.gutenberg.org/cache/epub/feeds/pg_catalog.csv.gz",
            ],
            check=True,
        )
        Path("gutenberg.part").rename(pg)
    with concurrent.futures.ThreadPoolExecutor(3) as pool:
        list(pool.map(fetch, files))
