"""Fetch one catalogued file into a private staging directory."""

import hashlib
import os
import re
import shutil
import subprocess
import tempfile
from collections.abc import Mapping
from pathlib import Path

from catalog_types import text_field

from manifests import verify


def select(path: Path, hit: Mapping[str, object]) -> tuple[int, int]:
    if hit.get("match_hash"):
        from archive_map import entries

        matches = [
            (i, size)
            for i, size, digest, _ in entries(path, text_field(hit, "btih"))
            if digest == hit["md5"]
        ]
        if len(matches) != 1:
            raise ValueError("No unique MD5 in this release")
        return matches[0]
    if hit.get("native_file"):
        listing = verify(path, text_field(hit, "btih"))
        filename = re.escape(text_field(hit, "native_file").removeprefix("./").encode())
        matches = re.findall(
            rb"^ *([0-9]+)\|\./(?:[^\r\n]*/)?"
            + filename
            + rb"\r?\n *\|[^\r\n]*\(([0-9,]+)\)\r?$",
            listing,
            re.M,
        )
        if len(matches) != 1:
            raise ValueError("No unique native filename in release")
        return int(matches[0][0]), int(matches[0][1].replace(b",", b""))
    if "group_name" in hit:
        from archive_map import select as select_hash

        return select_hash(path, hit)
    listing = verify(path, text_field(hit, "btih"))
    if hit.get("file_aacid"):
        source_id = re.escape(text_field(hit, "file_aacid").encode())
    else:
        identifier = hit["source_id"]
        if not isinstance(identifier, str | int | float | bytes | bytearray):
            raise TypeError("source_id must represent an integer")
        source_id = str(int(identifier)).encode()
    matches = re.findall(
        rb"^ *([0-9]+)\|\./[^\r\n]*/"
        + source_id
        + rb"\r?\n *\|[^\r\n]*\(([0-9,]+)\)\r?$",
        listing,
        re.M,
    )
    if len(matches) != 1:
        raise ValueError(
            "No unique file path for this source ID. Refusing to download a whole release."
        )
    index, length = matches[0]
    return int(index), int(length.replace(b",", b""))


def destination(hit: Mapping[str, object], folder: Path) -> Path:
    md5 = text_field(hit, "md5")
    if not re.fullmatch("[0-9a-f]{32}", md5):
        raise ValueError("Invalid catalog MD5")
    extension = hit.get("format") or ""
    if not isinstance(extension, str):
        raise AttributeError("Catalog format must be text")
    ext = extension.lower()
    if ext not in {
        "pdf",
        "epub",
        "mobi",
        "djvu",
        "djv",
        "fb2",
        "fb2.zip",
        "azw",
        "azw3",
        "txt",
        "rtf",
        "lit",
        "cbz",
        "cbr",
        "zip",
        "doc",
        "docx",
        "chm",
        "odt",
    }:
        ext = "bin"
    return folder / (md5 + "." + ext)


def transfer(path: Path, index: int, stage: Path, timeout: int | float,
             local: bool = False) -> Path:
    stage = stage.resolve()
    payload = stage / "book"
    options = (
        [
            "--disable-ipv6=true",
            "--enable-dht=false",
            "--enable-dht6=false",
            "--enable-peer-exchange=false",
            "--interface=127.0.0.1",
        ]
        if local
        else ["--enable-dht=true"]
    )
    subprocess.run(
        [
            "aria2c",
            "--no-conf",
            "--file-allocation=none",
            "--seed-time=0",
            "--allow-overwrite=false",
            "--auto-file-renaming=false",
            "--bt-enable-lpd=false",
            "--follow-torrent=false",
            "--follow-metalink=false",
            "--enable-mmap=false",
            "--summary-interval=15",
            f"--dir={stage}",
            f"--select-file={index}",
            f"--index-out={index}=book",
            *options,
            str(path.resolve()),
        ],
        check=True,
        timeout=timeout,
    )
    return payload


def download(path: Path, hit: Mapping[str, object], folder: Path,
             timeout: int | float = 600, *, local: bool = False) -> Path:
    target = destination(hit, folder)
    if target.exists() or target.is_symlink():
        raise FileExistsError(f"Already exists: {target}")
    index, size = select(path, hit)
    folder.mkdir(parents=True, exist_ok=True)
    if shutil.disk_usage(folder).free < size + 512 * 1024**2:
        raise OSError("Insufficient space for this file and 512 MiB of headroom")
    with tempfile.TemporaryDirectory(dir=folder, prefix=".swarmholler-") as tmp:
        stage = Path(tmp).resolve()
        payload = transfer(path, index, stage, timeout, local)
        if (
            payload.is_symlink()
            or not payload.is_file()
            or payload.stat().st_size != size
        ):
            raise ValueError("Selected file missing or wrong size")
        with payload.open("rb") as stream:
            digest = hashlib.file_digest(stream, "md5").hexdigest()
        if digest != hit["md5"]:
            raise ValueError("Catalog MD5 mismatch. Download discarded.")
        payload.chmod(0o600)
        os.link(payload, target)
    return target
