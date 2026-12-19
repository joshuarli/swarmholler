"""Compact DOI lookup for the April 2017 LibGen scimag metadata snapshot.

Data https://doi.org/10.6084/m9.figshare.5231245
Checksum https://github.com/greenelab/scihub/blob/master/download/libgen/tsv/checksums-sha256.txt
"""

import argparse
import csv
import hashlib
import json
import re
import struct
import subprocess
import tempfile
import time
from collections.abc import Iterable
from pathlib import Path
from typing import TypedDict

from catalog_types import json_object

ROOT = Path(__file__).resolve().parent / "aa-index"
INPUT = ROOT / "scimag.tsv.xz"
INDEX = ROOT / "scimag-20170407"
URL = "https://ndownloader.figshare.com/files/8935489"
SHA256 = "6d395fd668249e09475f1ad1d3eaf8729ba95c904c784060908a73fd3bddbd5f"
ENTRY = struct.Struct(">12sI16s")


def fingerprint(doi: str) -> bytes:
    """Use 96 bits to locate a candidate. Verify bytes separately against MD5."""
    return hashlib.sha256(doi.strip().lower().encode()).digest()[:12]


def _index(stream: Iterable[str], directory: Path) -> dict[str, int]:
    csv.field_size_limit(16 * 1024 * 1024)
    reader = csv.reader(stream, delimiter="\t")
    fields = next(reader)
    if len(fields) < 17 or fields[:2] != ["ID", "DOI"] or fields[16] != "MD5":
        raise ValueError("Unexpected scimag columns")
    start = time.monotonic()
    count = missing = skipped = 0
    # Avoid requiring 256 simultaneous open descriptors on macOS.
    buckets = [bytearray() for _ in range(256)]

    def flush(i: int) -> None:
        with (directory / f"{i:02x}").open("ab") as out:
            out.write(buckets[i])
        buckets[i].clear()

    for row in reader:
        if len(row) != len(fields):
            raise ValueError(f"Bad TSV row near line {reader.line_num}")
        if not row[1].strip():
            skipped += 1
            continue
        digest = fingerprint(row[1])
        try:
            md5 = bytes.fromhex(row[16])
        except ValueError:
            md5 = b""
        if len(md5) != 16 or not any(md5):
            missing += 1
            md5 = b""
        bucket = buckets[digest[0]]
        bucket.extend(ENTRY.pack(digest, int(row[0]), md5))
        if len(bucket) >= 65536:
            flush(digest[0])
        count += 1
        if count % 1000000 == 0:
            print(f"{count:,} rows in {time.monotonic() - start:.1f}s", flush=True)
    for i in range(256):
        flush(i)
    stats = dict(count=count, missing_md5=missing, missing_doi=skipped)
    (directory / "status.json").write_text(json.dumps(stats))
    return stats


def build() -> dict[str, int]:
    if INDEX.exists():
        raise FileExistsError(INDEX)
    ROOT.mkdir(exist_ok=True)
    if not INPUT.exists():
        part = INPUT.with_suffix(".xz.part")
        subprocess.run(
            ["curl", "-fsSL", "--retry", "3", "-C", "-", "-o", str(part), URL],
            check=True,
        )
        source = part
    else:
        source = INPUT
    with source.open("rb") as data:
        if hashlib.file_digest(data, "sha256").hexdigest() != SHA256:
            raise ValueError(f"Checksum mismatch for {source}")
    if source != INPUT:
        source.rename(INPUT)
    with tempfile.TemporaryDirectory(dir=ROOT) as staging:
        with subprocess.Popen(
            ["xz", "-dc", str(INPUT)],
            stdout=subprocess.PIPE,
            text=True,
            encoding="utf8",
        ) as process:
            output = process.stdout
            if output is None:
                raise RuntimeError("Missing decompressor pipe")
            stats = _index(output, Path(staging))
            if process.wait() != 0:
                raise ValueError("xz decompression failed")
        if stats["count"] + stats["missing_doi"] != 64195945:
            raise ValueError("Unexpected number of source records")
        Path(staging).rename(INDEX)
        return stats


def status() -> dict[str, object]:
    if not INDEX.exists():
        return dict(ready=False, count=0)
    return dict(ready=True, **json_object((INDEX / "status.json").read_text()))


class ScimagReference(TypedDict):
    scimag_id: int
    md5: str
    name: str
    zip_name: str


def older_lookup(doi: str) -> list[ScimagReference]:
    if not INDEX.exists():
        return []
    doi = re.sub(
        r"^(?:doi:\s*|https?://(?:dx\.)?doi\.org/)", "", doi.strip(), flags=re.I
    )
    digest = fingerprint(doi)
    data = (INDEX / f"{digest[0]:02x}").read_bytes()
    rows = []
    pos = data.find(digest)
    while pos >= 0:
        if pos % ENTRY.size == 0:
            _, num, md5 = ENTRY.unpack_from(data, pos)
            rows.append(reference(num, md5.hex() if any(md5) else ""))
        pos = data.find(digest, pos + 1)
    return rows


def reference(num: int, digest: str) -> ScimagReference:
    start = num // 100000 * 100000
    z = num // 1000 * 1000
    return ScimagReference(
        scimag_id=num,
        md5=digest,
        name=f"sm_{start:08d}-{start + 99999:08d}.torrent",
        zip_name=f"libgen.scimag{z:08d}-{z + 999:08d}.zip",
    )


def lookup(doi: str) -> list[ScimagReference]:
    """Combine the 2017 index with exact file links from local native shards."""
    from native_aa import DB, search

    matches = older_lookup(doi)
    if DB.is_file() and re.match(
        r"^(?:https?://(?:dx\.)?doi\.org/|doi:)?10\.", doi, re.I
    ):
        for row in search(doi):
            if not (row.get("scimag_id") and row.get("md5")):
                continue
            source_id, source_md5 = row["scimag_id"], row["md5"]
            if not isinstance(source_id, int) or not isinstance(source_md5, str):
                raise TypeError("native catalog has invalid SciMag reference fields")
            entry = reference(source_id, source_md5)
            if entry not in matches:
                matches.append(entry)
    return matches


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", help="build, status, or a DOI to look up")
    arg = parser.parse_args().command
    print(
        json.dumps(
            build() if arg == "build" else status() if arg == "status" else lookup(arg)
        )
    )
