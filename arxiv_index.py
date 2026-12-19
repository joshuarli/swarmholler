"""Compact local arXiv title and author catalog. DuckDB only needed for imports."""

import argparse
import hashlib
import json
import re
import sqlite3
import subprocess
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

from catalog_query import match_expression

ROOT = Path(__file__).resolve().parent
DB = ROOT / "arxiv.db"
BASE = "https://huggingface.co/datasets/librarian-bots/arxiv-metadata-snapshot/resolve"


def fetch(folder: Path, revision: str, name: str, digest: str) -> Path:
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


def build() -> None:
    import duckdb

    if DB.exists():
        raise SystemExit("arxiv.db already exists")
    manifest = json.loads((ROOT / "arxiv_source.json").read_text())
    with tempfile.TemporaryDirectory(dir=ROOT) as tmp:
        folder = Path(tmp)
        target = folder / "arxiv.db"
        with (
            closing(sqlite3.connect(target)) as db,
            closing(
                duckdb.connect(config={"threads": 2, "memory_limit": "512MB"})
            ) as con,
        ):
            db.executescript("""
            pragma journal_mode=off;
            pragma synchronous=off;
            pragma cache_size=-131072;
            create table papers(id text not null,title text,author text,year integer);
            """)
            with ThreadPoolExecutor(3) as pool:

                def get(item: tuple[str, str]) -> Path:
                    path = fetch(folder, manifest["revision"], *item)
                    output = path.with_suffix(".slim")
                    with closing(
                        duckdb.connect(config={"threads": 1, "memory_limit": "256MB"})
                    ) as reader:
                        reader.execute(
                            """copy (select id,trim(regexp_replace(title,'\\s+',' ','g')) as title,trim(regexp_replace(authors,'\\s+',' ','g')) as author,try_cast(regexp_extract(versions[1].created,'[12][0-9]{3}') as int) as year from read_parquet(?)) to ? (format parquet,compression zstd)""",
                            [str(path), str(output)],
                        )
                    path.unlink()
                    return output

                for path in pool.map(get, manifest["files"].items()):
                    cur = con.execute("select * from read_parquet(?)", [str(path)])
                    while rows := cur.fetchmany(10000):
                        db.executemany("insert into papers values(?,?,?,?)", rows)
                    path.unlink()
                    db.commit()
                    print("Indexed rows", db.total_changes, flush=True)
            if db.total_changes != 3224635:
                raise ValueError("Unexpected number of records")
            db.executescript("""
            -- Some legacy IDs appear twice. Keep one row for each paper.
            delete from papers where rowid not in (select min(rowid) from papers group by id);
            create unique index ids on papers(id);
            create virtual table terms using fts5(title,author,content='papers',tokenize='unicode61 remove_diacritics 2',detail=column,columnsize=0);
            insert into terms(terms) values('rebuild');
            insert into terms(terms,rank) values('integrity-check',1);
            """)
        target.rename(DB)


def search(q: str = "", title: str = "", author: str = "", offset: int = 0,
           limit: int = 40) -> list[dict[str, object]]:
    """AND across indexed tokens, with optional prefixes or an exact arXiv ID."""
    query = q.strip()
    match = re.fullmatch(
        r"(?:arxiv:|https?://arxiv\.org/(?:abs|pdf)/)?([0-9]{4}\.[0-9]{4,5}|[a-z.-]+/\d{7})(?:v\d+)?(?:\.pdf)?",
        query,
        re.IGNORECASE,
    )
    predicates = []
    params: list[str] = []
    if match:
        predicates.append("p.id = ?")
        params.append(match[1])
        query = ""
    clauses = match_expression(query, title, author)
    if clauses:
        predicates.append("p.rowid IN (SELECT rowid FROM terms WHERE terms MATCH ?)")
        params.append(clauses)
    if not predicates:
        return []
    with closing(sqlite3.connect(DB.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
        rows = db.execute(
            "SELECT id,title,author,year FROM papers p WHERE "
            + " AND ".join(predicates)
            + " ORDER BY p.rowid LIMIT ? OFFSET ?",
            [*params, limit, offset],
        )
        return [
            {
                "title": name,
                "author": authors,
                "year": year,
                "source_id": "arxiv:" + key,
                "url": "https://arxiv.org/abs/" + key,
                "pdf_url": "https://arxiv.org/pdf/" + key,
                "format": "pdf",
            }
            for key, name, authors, year in rows
        ]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["build"])
    parser.parse_args()
    build()
