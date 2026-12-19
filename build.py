import csv
import gzip
import os
import shutil
import sqlite3
import sys
import time
from collections.abc import Iterable
from pathlib import Path

import duckdb

from fetch import fetch, files

out = Path("swarmholler.db")
tmp = Path("building.db")
if out.exists() or tmp.exists():
    sys.exit("Use a fresh build directory")
db = sqlite3.connect(tmp)
db.executescript("""
pragma journal_mode=off;
pragma synchronous=off;
pragma cache_size=-196608;
create table books(id integer primary key,title text,author text,year text,lang text,format text,md5 blob,source_id integer);
""")
reader = duckdb.connect(config={"threads": 2, "memory_limit": "512MB"})


def add(rows: Iterable[tuple[object, ...]]) -> None:
    db.executemany(
        "insert into books(title,author,year,lang,format,md5,source_id) values(?,?,?,?,?,?,?)",
        rows,
    )


with gzip.open("gutenberg.csv.gz", "rt", encoding="utf-8-sig", newline="") as stream:
    add(
        (r["Title"], r["Authors"], "", r["Language"], "", None, -int(r["Text#"]))
        for r in csv.DictReader(stream)
        if r["Text#"].isdigit() and r["Type"] == "Text"
    )
for f in files:
    p = Path(f["rfilename"])
    while not p.exists():
        if "--wait" not in sys.argv:
            sys.exit(f"Missing {p}")
        time.sleep(2)
    fetch(f)
    if shutil.disk_usage(".").free < 4 * 1024**3:
        sys.exit("Low disk space")
    cur = reader.execute(
        """select trim(coalesce(title,'')),trim(coalesce(author,'')),year,language,extension,
        case when regexp_full_match(md5,'[a-fA-F0-9]{32}') then unhex(md5) end,zlibrary_id
        from read_parquet(?)""",
        [str(p)],
    )
    while rows := cur.fetchmany(25000):
        add(rows)
    db.commit()
    print(db.total_changes, flush=True)
print("indexing", flush=True)
db.executescript("""
create virtual table words using fts5(title,author,content='books',content_rowid='id',tokenize='unicode61 remove_diacritics 2',detail=column,columnsize=0);
insert into words(words) values('rebuild');
insert into words(words,rank) values('integrity-check',1);
create index hashes on books(md5) where md5 is not null;
""")
print(
    db.execute(
        "select count(*),count(md5),count(*) filter(where source_id<0) from books"
    ).fetchone(),
    flush=True,
)
db.close()
os.rename(tmp, out)
