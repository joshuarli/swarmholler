"""Independent AA Z-Library 3 metadata index. Reported hashes are not verified file hashes."""

import argparse
import gzip
import hashlib
import json
import re
import sqlite3
import subprocess
import tempfile
from collections.abc import Collection, Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

from catalog_query import match_expression
from catalog_types import json_object

ROOT = Path(__file__).resolve().parent
DB = ROOT / "zlib3.db"
BASE = "https://huggingface.co/datasets/P1ayer-1/annas-zlib3-index/resolve"
CREATE = """
create table books(zlibrary_id integer, aacid text, title text, author text, year text, lang text, format text, md5_reported text, filesize_reported integer, isbns text, date_added text);
"""
INDEX = """
create index numeric_ids on books(zlibrary_id);
create index reported on books(md5_reported);
create index record_ids on books(aacid);
create virtual table terms using fts5(title,author,content='books',tokenize='unicode61 remove_diacritics 2',detail=column,columnsize=0);
insert into terms(terms) values('rebuild');
insert into terms(terms,rank) values('integrity-check',1);
"""


def build() -> None:
    import duckdb

    if DB.exists():
        raise SystemExit("zlib3.db already exists")
    manifest = json_object((ROOT / "zlib3_source.json").read_text())
    revision = manifest["revision"]
    files = manifest["files"]
    if not isinstance(revision, str) or not isinstance(files, dict):
        raise ValueError("Invalid zlib3 source manifest")
    inputs: list[tuple[str, str]] = []
    for name, digest in files.items():
        if not isinstance(name, str) or not isinstance(digest, str):
            raise ValueError("Invalid zlib3 source filename or digest")
        inputs.append((name, digest))
    with tempfile.TemporaryDirectory(dir=ROOT) as tmp:
        folder = Path(tmp)
        target = folder / "zlib3.db"

        def fetch(item: tuple[str, str]) -> Path:
            name, digest = item
            path = folder / Path(name).name
            subprocess.run(
                [
                    "curl",
                    "-fsSL",
                    "--retry",
                    "2",
                    "--max-time",
                    "300",
                    "-o",
                    str(path),
                    f"{BASE}/{revision}/{name}",
                ],
                check=True,
            )
            with path.open("rb") as stream:
                if hashlib.file_digest(stream, "sha256").hexdigest() != digest:
                    raise ValueError(f"Checksum failed for {name}")
            print("Verified", name, flush=True)
            return path

        with (
            closing(sqlite3.connect(target)) as db,
            closing(
                duckdb.connect(config={"threads": 2, "memory_limit": "512MB"})
            ) as con,
        ):
            db.executescript(
                "pragma journal_mode=off; pragma synchronous=off; pragma cache_size=-131072;"
                + CREATE
            )
            with ThreadPoolExecutor(3) as pool:
                for path in pool.map(fetch, inputs):
                    cur = con.execute(
                        """select metadata.zlibrary_id,aacid,trim(coalesce(metadata.title,'')),trim(coalesce(metadata.author,'')),metadata.year,metadata.language,metadata.extension,lower(metadata.md5_reported),metadata.filesize_reported,to_json(metadata.isbns),metadata.date_added from read_parquet(?)""",
                        [str(path)],
                    )
                    while rows := cur.fetchmany(10000):
                        db.executemany(
                            "insert into books values(?,?,?,?,?,?,?,?,?,?,?)", rows
                        )
                    path.unlink()
                    db.commit()
                    print("Imported", db.total_changes, flush=True)
            if db.total_changes != 2630955:
                raise ValueError("Unexpected record count")
            db.executescript(INDEX)
        target.rename(DB)


RELEASE_NAME = re.compile(
    r"annas_archive_data__aacid__zlib3_files__([0-9]{8}T[0-9]{6}Z)--[0-9]{8}T[0-9]{6}Z[.]torrent"
)
FILE_ID = re.compile(
    rb"aacid__zlib3_files__([0-9]{8}T[0-9]{6}Z)__([0-9]+)__[a-zA-Z0-9]+"
)


def release_table(inventory: Path) -> dict[str, tuple[str, str]]:
    releases: dict[str, tuple[str, str] | None] = {}
    inventory_rows: object = json.loads(inventory.read_bytes())
    if not isinstance(inventory_rows, list):
        raise ValueError("Expected a zlib3 inventory list")
    for item in inventory_rows:
        if not isinstance(item, dict):
            raise ValueError("Expected a zlib3 inventory entry")
        fields: dict[str, object] = {
            key: value for key, value in item.items() if isinstance(key, str)
        }
        name = fields["display_name"]
        if not isinstance(name, str):
            raise ValueError("Expected a zlib3 release filename")
        match = RELEASE_NAME.fullmatch(name)
        if not match or fields.get("obsolete"):
            continue
        raw_btih = fields["btih"]
        if not isinstance(raw_btih, str):
            raise ValueError("Invalid torrent hash")
        btih = raw_btih.lower()
        if not re.fullmatch(r"[a-f0-9]{40}", btih):
            raise ValueError("Invalid torrent hash")
        timestamp = match[1]
        if releases.setdefault(timestamp, (name, btih)) != (name, btih):
            releases[timestamp] = None
    return {k: v for k, v in releases.items() if v is not None}


def file_rows(
    stream: Iterable[bytes], releases: Collection[str], first: int, last: int
) -> Iterator[tuple[int, str, str, str]]:
    if (
        next(iter(stream), b"").strip()
        != b'"aacid","primary_id","md5","byte_offset","byte_length"'
    ):
        raise ValueError("Unexpected zlib3_files header")
    for line in stream:
        fields = line.split(b",")
        if len(fields) != 5:
            raise ValueError("Unexpected zlib3_files layout")
        key, primary, digest = (value.strip(b'"') for value in fields[:3])
        match = FILE_ID.fullmatch(key)
        if not match or match[2] != primary:
            continue
        identifier = int(primary)
        if identifier < first or identifier > last:
            continue
        stamp: object = match[1]
        if not isinstance(stamp, bytes):
            raise ValueError("Invalid zlib3 release timestamp")
        group = stamp.decode()
        if group not in releases or not re.fullmatch(rb"[0-9a-fA-F]{32}", digest):
            continue
        yield identifier, key.decode(), digest.decode().lower(), group


def map_files(source: Path, inventory: Path) -> None:
    """Require agreement between record ID, file ID, digest and a unique release."""
    target = DB.with_name("zlib3_files.db")
    if target.exists():
        raise SystemExit("zlib3_files.db already exists")
    releases = release_table(inventory)
    if not releases:
        raise ValueError("Missing zlib3_files release names")
    with tempfile.TemporaryDirectory(dir=DB.parent) as tmp:
        work = Path(tmp) / target.name
        # URI handling must be enabled on the connection for ATTACH, even
        # on SQLite builds that default it off. Both paths are local and
        # Path.as_uri escapes URI metacharacters before fixed options.
        with closing(sqlite3.connect(work.resolve().as_uri() + "?mode=rwc", uri=True)) as db:
            db.execute(
                "attach database ? as catalog", (DB.as_uri() + "?mode=ro&immutable=1",)
            )
            bounds = db.execute(
                "select min(zlibrary_id),max(zlibrary_id) from catalog.books"
            ).fetchone()
            if bounds is None:
                raise ValueError("Missing zlib3 numeric ID bounds")
            first, last = bounds
            if not isinstance(first, int) or not isinstance(last, int):
                raise ValueError("Missing zlib3 numeric ID bounds")
            db.executescript("""
                pragma journal_mode=off;
                pragma synchronous=off;
                pragma cache_size=-120000;
                create table releases(stamp text primary key,name text,btih text);
                create table links(zlibrary_id integer primary key,file_aacid text,md5 text,stamp text);
            """)
            db.executemany(
                "insert into releases values(?,?,?)",
                ((stamp, *pair) for stamp, pair in releases.items()),
            )
            with gzip.open(source) as stream:
                db.executemany(
                    """insert into links values(?,?,?,?)
                on conflict(zlibrary_id) do update set file_aacid=null""",
                    file_rows(stream, releases, first, last),
                )
            db.execute("""delete from links where file_aacid is null or not exists
              (select 1 from catalog.books b where b.zlibrary_id=links.zlibrary_id and b.md5_reported=links.md5)""")
            db.commit()
            count = db.execute("select count(*) from links").fetchone()
            if not count or not count[0]:
                raise ValueError("No matching records")
            print("Linked", count[0])
        work.rename(target)


def search(
    q: str = "", title: str = "", author: str = "", offset: int = 0, limit: int = 40
) -> list[dict[str, object]]:
    """Fielded search, or lookup by reported hash, source ID or AA record ID."""
    query = q.strip()
    conditions = []
    params: list[str | int] = []
    if re.fullmatch("[0-9a-fA-F]{32}", query):
        conditions.append("md5_reported=?")
        params.append(query.lower())
        query = ""
    elif re.fullmatch(r"zlib3:[0-9]{1,18}", query, re.IGNORECASE):
        conditions.append("zlibrary_id=?")
        params.append(int(query[6:]))
        query = ""
    elif query.startswith("aacid__zlib3_records__"):
        conditions.append("aacid=?")
        params.append(query)
        query = ""
    expression = match_expression(query, title, author)
    if expression:
        conditions.append("rowid in (select rowid from terms where terms match ?)")
        params.append(expression)
    if not conditions:
        return []
    with closing(sqlite3.connect(DB.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
        db.row_factory = sqlite3.Row
        mapping = DB.with_name("zlib3_files.db")
        linked = mapping.is_file()
        if linked:
            db.execute(
                "attach database ? as m", (mapping.as_uri() + "?mode=ro&immutable=1",)
            )
        records: list[dict[str, object]] = []
        for row in db.execute(
            "select * from books where "
            + " and ".join(conditions)
            + " order by rowid limit ? offset ?",
            [*params, limit, offset],
        ):
            hit: dict[str, object] = dict(row)
            hit["source_id"] = f"zlib3:{row['zlibrary_id']}"
            hit["md5"] = ""
            hit["isbns"] = json.loads(row["isbns"] or "[]") or []
            if linked:
                file = db.execute(
                    "select file_aacid,md5,name,btih from m.links join m.releases using(stamp) where zlibrary_id=? and md5=?",
                    (row["zlibrary_id"], row["md5_reported"]),
                ).fetchone()
                if file:
                    hit.update(dict(file))
            records.append(hit)
        return records


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="command", required=True)
    actions.add_parser("build")
    mapping = actions.add_parser("map")
    mapping.add_argument("source", type=Path, help="AA zlib3_files MariaDB .dat.gz")
    mapping.add_argument("inventory", type=Path, help="torrents.json")
    args = parser.parse_args()
    if args.command == "build":
        build()
    else:
        map_files(args.source, args.inventory)
