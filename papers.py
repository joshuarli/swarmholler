"""Index the IACR Cryptology ePrint Archive's CC0 metadata from a local mirror."""

import argparse
import json
import re
import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path
from typing import TypedDict

from catalog_query import match_expression

ROOT = Path(__file__).resolve().parent
DB = ROOT / "papers.db"
DEFAULT_MIRROR = ROOT.parent / "IACR-eprint-mirror"


class PaperHit(TypedDict):
    title: str | None
    author: str | None
    year: str
    source_id: str
    url: str
    local_path: str | None
    rights: str | None
    format: str
    lang: str
    md5: str


def identifier(value: str) -> str:
    m = re.fullmatch(r"(?:iacr:)?([0-9]{4})/([0-9]{1,4})", value.strip(), re.I)
    if not m:
        raise ValueError("Expected an ePrint ID like 1996/001")
    return f"{m[1]}/{int(m[2]):03d}"


def local_pdf(root: Path, key: str, relative: str | None) -> str | None:
    if not relative or not re.fullmatch(r"[0-9]{4}/[0-9]{1,4}\.pdf", relative):
        return None
    if identifier(relative[:-4]) != key:
        return None
    path = (root / relative).resolve()
    return str(path) if path.is_relative_to(root) and path.is_file() else None


def build(mirror: Path = DEFAULT_MIRROR, live: Path | None = None) -> tuple[int, int]:
    mirror = mirror.resolve(strict=True)
    if live is None:
        snapshots = sorted(mirror.glob(".git/eprint/????-??-??/live.jsonl"))
        if not snapshots:
            raise FileNotFoundError(
                "No dated live.jsonl found. Run your mirror updater or pass --live PATH."
            )
        live = snapshots[-1]
    count = available = 0
    with tempfile.TemporaryDirectory(dir=DB.parent) as tmp:
        output = Path(tmp) / "papers.db"
        with closing(sqlite3.connect(output)) as db, live.open(encoding="utf8") as src:
            db.executescript("""
                create table papers(key text primary key,title text,author text,rights text,relative text);
                create table config(root text);
                create virtual table words using fts5(title,author,content='papers',tokenize='unicode61 remove_diacritics 2');
            """)
            db.execute("insert into config values(?)", (str(mirror),))
            for line in src:
                r = json.loads(line)
                if r.get("deleted"):
                    continue
                key = identifier(r["id"])
                relative = r.get("local")
                available += bool(local_pdf(mirror, key, relative))
                db.execute(
                    "insert into papers values(?,?,?,?,?)",
                    (
                        key,
                        r["title"],
                        "; ".join(r["creators"]),
                        r.get("rights"),
                        relative,
                    ),
                )
                count += 1
            if not count:
                raise ValueError("Empty catalog")
            db.execute("insert into words(words) values('rebuild')")
            db.execute("insert into words(words,rank) values('integrity-check',1)")
            db.commit()
        output.replace(DB)
    return count, available


def _rows(sql: str, args: tuple[str | int, ...]) -> list[PaperHit]:
    if not DB.is_file():
        return []
    with closing(sqlite3.connect(DB.as_uri() + "?mode=ro", uri=True)) as db:
        root = Path(db.execute("select root from config").fetchone()[0])
        return [
            PaperHit(
                title=title,
                author=author,
                year=key[:4],
                source_id="iacr:" + key,
                url="https://eprint.iacr.org/" + key,
                local_path=local_pdf(root, key, relative),
                rights=rights,
                format="pdf",
                lang="",
                md5="",
            )
            for key, title, author, rights, relative in db.execute(sql, args)
        ]


def by_id(source_id: str) -> PaperHit | None:
    try:
        key = identifier(source_id)
    except ValueError:
        return None
    rows = _rows("select * from papers where key=?", (key,))
    return rows[0] if rows else None


def search(q: str = "", title: str = "", author: str = "", offset: int = 0,
           limit: int = 40) -> list[PaperHit]:
    if re.fullmatch(r"(?:iacr:)?[0-9]{4}/[0-9]{1,4}", q.strip(), re.I) and not (
        title or author
    ):
        row = by_id(q)
        return [row] if row and not offset and limit else []
    expression = match_expression(q, title, author)
    if not expression:
        return []
    return _rows(
        """select papers.* from words join papers on papers.rowid=words.rowid
                    where words match ? order by substr(papers.key,1,4) desc, cast(substr(papers.key,6) as integer) desc limit ? offset ?""",
        (expression, limit, offset),
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["build"])
    parser.add_argument("--mirror", type=Path, default=DEFAULT_MIRROR)
    parser.add_argument(
        "--live",
        type=Path,
        help="Override the newest .git/eprint/YYYY-MM-DD/live.jsonl",
    )
    args = parser.parse_args()
    try:
        count, available = build(args.mirror, args.live)
    except (OSError, ValueError, sqlite3.Error) as exc:
        parser.error(str(exc))
    print(f"{count:,} papers indexed, {available:,} local PDFs")
