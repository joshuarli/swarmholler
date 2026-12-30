"""Check the installed slice against fresh raw records and independent FTS postings."""

from contextlib import closing
import hashlib
import json
import sqlite3

import metadata_core as catalog
from federation import local


def compare(family: str) -> dict[str, object]:
    path = catalog.segment(family)
    source = catalog.ROOT / ".work" / "tmp" / (family + ".prefix")
    before = path.stat()
    if catalog.install(source, family) != 0 or before.st_ino != path.stat().st_ino:
        raise ValueError("Expected a verified replay without replacement")
    with (closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db,
          path.open("rb") as stream):
        db.execute("CREATE VIRTUAL TABLE temp.actual USING fts5vocab(main,terms,instance)")
        rows: list[bytes] = []
        for row in catalog.records(source, catalog.pinned(family)):
            line = row.origin.line
            number, index = divmod(line - 1, catalog.BLOCK_ROWS)
            if not index:
                rows = catalog.block(db, number)
            if catalog.decode(row.origin, rows[index]) != row:
                raise ValueError(f"Core mismatch at {family} line {line}")
        return dict(sha256=hashlib.file_digest(stream, "sha256").hexdigest(),
                    display_rows=catalog.PREFIX_ROWS,
                    exact_postings=db.execute("SELECT count(*) FROM claims").fetchone()[0],
                    text_postings=db.execute("SELECT count(*) FROM actual").fetchone()[0])


if __name__ == "__main__":
    verified = {name: compare(name) for name in catalog.FAMILIES}
    results = {}
    for query in ("quantum", "oclc:22366642", "doi:10.1016/0040-4039(76)80119-0"):
        hits = local(None, "metadata", query, limit=20)
        if not hits or hits != local(None, "metadata", query, limit=3) + local(
                None, "metadata", query, offset=3, limit=17):
            raise ValueError("Missing hit or unstable page")
        results[query] = len(hits)
    print(json.dumps(dict(verified=verified, hits=results, budget=catalog.budget()), indent=2))
