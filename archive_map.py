"""Incrementally index MD5-named files in an Anna's Archive torrent inventory.

    python3 archive_map.py import torrents.json aa-index/
    python3 archive_map.py lookup 0048693a3b241bf744f8b4d36e21dc5b

Only local files are read. A name containing a hash is a candidate until the
actual downloaded bytes have also been verified.
"""

import argparse
import json
import os
import re
import sqlite3
import subprocess
import sys
from collections.abc import Iterable, Iterator, Mapping
from contextlib import closing
from pathlib import Path
from typing import TypedDict

DB = Path(__file__).resolve().with_name("archive_map.db")
HASH = re.compile(rb"(?<![0-9a-f])([0-9a-f]{32})(?![0-9a-f])", re.IGNORECASE)
FILE = re.compile(rb"^ *([0-9]+)\|\./(.+)$")
SIZE = re.compile(rb"^ *\|[^\r\n]*\(([0-9,]+)\)$")


ReleaseKey = str | tuple[str, str]
ReleaseRef = tuple[str, str, str, str]


class FileHit(TypedDict):
    btih: str
    name: str
    index: int
    size: int
    md5: str
    group_name: str
    url: str
    extension: str


def entries(path: Path, btih: str) -> Iterator[tuple[int, int, str, str]]:
    """Stream aria2's own one-based selection order. Consume through EOF."""
    with subprocess.Popen(
        ["aria2c", "--no-conf", "--show-files=true", str(path.resolve())],
        env={**os.environ, "LC_ALL": "C"},
        stdout=subprocess.PIPE,
    ) as proc:
        try:
            stream = proc.stdout
            assert stream is not None  # subprocess.PIPE supplies the stream.
            seen = False
            index = 0
            for raw in stream:
                line = raw.rstrip(b"\r\n")
                if line.startswith(b"Info Hash: "):
                    if seen or line[11:].lower() != btih.encode():
                        raise ValueError("Torrent infohash mismatch")
                    seen = True
                    continue
                match = FILE.fullmatch(line)
                if not match:
                    continue
                index += 1
                if not seen or int(match[1]) != index:
                    raise ValueError("Invalid torrent file order")
                size = SIZE.fullmatch(next(stream, b"").rstrip(b"\r\n"))
                if not size:
                    raise ValueError("Missing torrent file length")
                name = match[2].rsplit(b"/", 1)[-1]
                candidates = HASH.findall(name)
                if len(candidates) != 1:
                    continue
                ext = re.search(rb"[.]([a-zA-Z0-9]{1,12})$", name)
                digest = candidates[0]
                assert isinstance(digest, bytes)  # A single bytes capture.
                yield (
                    index,
                    int(size[1].replace(b",", b"")),
                    bytes(digest).decode().lower(),
                    bytes(ext.group(1)).decode().lower() if ext else "",
                )
            if proc.wait() or not seen or not index:
                raise ValueError("Incomplete torrent listing")
        finally:
            if proc.poll() is None:
                proc.kill()


def select(path: Path, hit: Mapping[str, object]) -> tuple[int, int]:
    btih = hit["btih"]
    if not isinstance(btih, str):
        raise ValueError("Invalid selected infohash")
    found = None
    for idx, size, digest, _ in entries(path, btih):
        if (idx, size, digest) == (hit["index"], hit["size"], hit["md5"]):
            found = (idx, size)
    if not found:
        raise ValueError("Manifest does not match selected file")
    return found


def lookup(md5: str) -> list[FileHit]:
    if not DB.is_file() or not re.fullmatch("[a-fA-F0-9]{32}", md5):
        return []
    with closing(sqlite3.connect(DB.as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        return [
            FileHit(
                btih=row["btih"], name=row["name"], index=row["index"],
                size=row["size"], md5=row["md5"], group_name=row["group_name"],
                url=row["url"], extension=row["extension"],
            )
            for row in db.execute(
                """
            select btih,name,idx as "index",size,lower(hex(md5)) as md5,group_name,url,extension
            from files join releases on releases.id=files.release
            where md5=? order by name,idx
        """,
                (bytes.fromhex(md5),),
            )
        ]


def inventory(path: Path) -> dict[ReleaseKey, ReleaseRef | None]:
    mapping: dict[ReleaseKey, ReleaseRef | None] = {}
    rows: object = json.loads(path.read_bytes())
    if not isinstance(rows, list):
        raise ValueError("Expected an inventory array")
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("Expected an inventory record")
        fields = {k: v for k, v in row.items() if isinstance(k, str)}
        btih = fields["btih"]
        name = fields["display_name"]
        group = fields["group_name"]
        url = fields["url"]
        if not (
            isinstance(btih, str) and isinstance(name, str)
            and isinstance(group, str) and isinstance(url, str)
        ):
            raise ValueError("Expected string inventory fields")
        h = btih.lower()
        if not re.fullmatch("[0-9a-f]{40}", h):
            raise ValueError("Bad inventory infohash")
        for key in (
            name,
            h + ".torrent",
            url.split("/torrents/")[-1],
            (group, name),
        ):
            ref = (h, name, group, url)
            if mapping.setdefault(key, ref) != ref:
                mapping[key] = None
    return mapping


def add(db: sqlite3.Connection, path: Path, ref: ReleaseRef) -> int | None:
    if db.execute("select 1 from releases where btih=?", ref[:1]).fetchone():
        return None
    with db:
        release = db.execute(
            "insert into releases(btih,name,group_name,url) values(?,?,?,?)", ref
        ).lastrowid
        rows = (
            (bytes.fromhex(digest), release, idx, size, ext)
            for idx, size, digest, ext in entries(path, ref[0])
        )
        return db.executemany("insert into files values(?,?,?,?,?)", rows).rowcount


def build(source: Path, paths: Iterable[Path]) -> int:
    names = inventory(source)
    errors = 0
    with closing(sqlite3.connect(DB, timeout=30)) as db:
        db.executescript("""
            create table if not exists releases(id integer primary key,btih text unique,name text,group_name text,url text);
            create table if not exists files(md5 blob,release integer,idx integer,size integer,extension text,primary key(md5,release,idx)) without rowid;
        """)
        for arg in paths:
            for path in arg.rglob("*.torrent") if arg.is_dir() else [arg]:
                ref = names.get(path.name)
                try:
                    if not ref:
                        raise ValueError("Name absent or ambiguous in inventory")
                    count = add(db, path, ref)
                    if count is not None:
                        print(path, count, flush=True)
                except (ValueError, OSError) as exc:
                    errors += 1
                    print(path, exc, file=sys.stderr)
    return errors


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    subs = parser.add_subparsers(dest="action", required=True)
    cmd = subs.add_parser("import")
    cmd.add_argument("inventory", type=Path)
    cmd.add_argument("paths", nargs="+", type=Path)
    subs.add_parser("lookup").add_argument("md5")
    args = parser.parse_args()
    if args.action == "lookup":
        print(json.dumps(lookup(args.md5), indent=2))
    else:
        sys.exit(int(bool(build(args.inventory, args.paths))))
