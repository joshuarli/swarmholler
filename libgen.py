"""Offline LibGen.rs catalog from Anna's Archive's MariaDB CSV exports."""

import argparse
import csv
import gzip
import os
import re
import sqlite3
import tempfile
from collections.abc import Iterator
from contextlib import closing
from pathlib import Path

from catalog_query import match_expression

ROOT = Path(__file__).resolve().parent
DB = ROOT / "libgen.db"
SOURCE = ROOT / "aa-index/native/aa_derived_mirror_metadata_20260208/mariadb"
TABLES = {"fiction": "fiction", "nonfiction": "updated"}
FIELDS = ("id", "md5", "title", "author", "year", "language", "extension")


def records(path: Path, family: str) -> Iterator[tuple[str, int, bytes | None, str, str, str, str, str]]:
    """Read the selected columns by header, independent of SQL schema order."""
    with gzip.open(path, "rt", encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream, escapechar="\\", strict=True)
        header = [s.strip().strip("`").lower() for s in next(reader, ())]
        if not set(FIELDS).issubset(header):
            raise ValueError(f"Unsupported columns in {path}: {header[:10]}")
        indexes = [header.index(k) for k in FIELDS]
        for row in reader:
            if len(row) != len(header):
                raise ValueError(
                    f"Wrong column count in {path} at line {reader.line_num}"
                )
            key, md5, title, author, year, lang, extension = [row[i] for i in indexes]
            if md5 in ("", "N", "NULL"):
                digest = None
            elif len(md5) == 32:
                digest = bytes.fromhex(md5)
            else:
                raise ValueError(f"Unexpected MD5 for {family}:{key}")
            yield family, int(key), digest, title, author, year, lang, extension.lower()


def build(source: Path = SOURCE) -> None:
    if DB.exists():
        raise FileExistsError(DB)
    with tempfile.TemporaryDirectory(dir=DB.parent) as tmp:
        path = Path(tmp) / "libgen.db"
        with closing(sqlite3.connect(path)) as db:
            db.executescript("""
            pragma journal_mode=off;
            pragma synchronous=off;
            pragma cache_size=-131072;
            create table books(family text,id integer,md5 blob,title text,author text,year text,lang text,extension text);
            """)
            for family, table in TABLES.items():
                files = sorted(
                    source.glob(f"allthethings.libgenrs_{table}.[0-9]*.dat.gz")
                )
                if not files:
                    raise FileNotFoundError(
                        f"Missing libgenrs_{table} export in {source}"
                    )
                for file in files:
                    start = db.total_changes
                    db.executemany(
                        "insert into books values(?,?,?,?,?,?,?,?)",
                        records(file, family),
                    )
                    if db.total_changes == start:
                        raise ValueError(f"Empty export: {file}")
                    db.commit()
                    print(file.name, db.total_changes - start, "records", flush=True)
            db.executescript("""
            create unique index source_ids on books(id,family);
            create index hashes on books(md5) where md5 is not null;
            create virtual table terms using fts5(title,author,content='books',tokenize='unicode61 remove_diacritics 2',detail=column,columnsize=0);
            insert into terms(terms) values('rebuild');
            insert into terms(terms,rank) values('integrity-check',1);
            """)
        os.link(path, DB)


def search(q: str = "", title: str = "", author: str = "", offset: int = 0,
           limit: int = 40) -> list[dict[str, object]]:
    text = q.strip()
    where = []
    args: list[str | bytes | int] = []
    if match := re.fullmatch(r"(?:md5:)?([0-9a-f]{32})", text, re.I):
        where.append("md5=?")
        args.append(bytes.fromhex(match[1]))
        text = ""
    elif match := re.fullmatch(
        r"libgenrs:(fiction|nonfiction):([0-9]{1,10})", text, re.I
    ):
        where.append("family=? and id=?")
        args.extend([match[1].lower(), int(match[2])])
        text = ""
    terms = match_expression(text, title, author)
    if terms:
        where.append(
            "rowid in (select rowid from terms where terms match ? limit ? offset ?)"
            if not where
            else "rowid in (select rowid from terms where terms match ?)"
        )
        args.append(terms)
        if len(where) == 1:
            args.extend([limit, offset])
            offset = 0
    if not where:
        return []
    with closing(sqlite3.connect(DB.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
        db.row_factory = sqlite3.Row
        rows = db.execute(
            """select 'libgenrs:'||family||':'||id as source_id,lower(hex(md5)) as md5,title,author,year,lang,extension as format from books where """
            + " and ".join(where)
            + " order by rowid limit ? offset ?",
            [*args, limit, offset],
        )
        return [dict(row) for row in rows]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["build"])
    parser.add_argument("--source", type=Path, default=SOURCE)
    build(parser.parse_args().source)
