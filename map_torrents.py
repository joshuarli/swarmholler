"""Join only exact, unambiguous release names to a local inventory."""

import json
import os
import re
import sqlite3
import sys
from pathlib import Path

import duckdb

from fetch import fetch, files


def build(path: str | os.PathLike[str]) -> None:
    entries = json.loads(Path(path).read_text())
    hashes = {}
    for e in entries:
        btih = e["btih"].lower()
        name = e["display_name"]
        if not re.fullmatch("[0-9a-f]{40}", btih):
            raise ValueError("Invalid infohash")
        if hashes.setdefault(name, btih) != btih:
            hashes[name] = None
    tmp = Path("mapping.db")
    if tmp.exists():
        sys.exit("mapping.db already exists")
    db = sqlite3.connect(tmp)
    db.executescript("""pragma journal_mode=off;pragma synchronous=off;pragma cache_size=-120000;
    create table releases(id integer primary key,name text unique,btih text);
    create table links(source_id integer primary key,release integer);""")
    source = duckdb.connect(config={"threads": 2})
    ids = {}
    for f in files:
        fetch(f)
        cur = source.execute(
            "select zlibrary_id,pilimi_torrent from read_parquet(?) where pilimi_torrent is not null and md5 is not null",
            [f["rfilename"]],
        )
        while batch := cur.fetchmany(50000):
            for name in set(name for _, name in batch):
                if name not in ids and hashes.get(name):
                    ids[name] = db.execute(
                        "insert into releases(name,btih) values(?,?)",
                        (name, hashes[name]),
                    ).lastrowid
            db.executemany(
                "insert into links values(?,?)",
                ((key, ids[name]) for key, name in batch if name in ids),
            )
    db.commit()
    print(
        len(ids),
        "releases",
        db.execute("select count(*) from links").fetchone()[0],
        "records",
    )
    db.close()
    tmp.replace("releases.db")


if __name__ == "__main__":
    build(sys.argv[1])
