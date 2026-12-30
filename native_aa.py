"""Import Anna's Archive Elasticsearch JSON exports, one atomic shard at a time.

python3 native_aa.py import aarecords__0.json.gz aarecords_journals__0.json.gz
python3 native_aa.py status
"""

import argparse
import shutil
import gzip as standard_gzip

try:
    from isal import igzip as gzip
except ImportError:
    import gzip
import hashlib
import io
import json
import os
import re
import sqlite3
import sys
import tempfile
from collections.abc import Callable, Generator, Iterable, Iterator, Mapping, Sequence
from contextlib import closing, contextmanager
from pathlib import Path
from typing import IO, Protocol, TypeGuard

from catalog_query import match_expression

try:
    from orjson import loads
except ImportError:
    loads = json.loads


DB = Path(__file__).resolve().with_name("native_aa.db")
MAX_RECORD_BYTES = 16 * 1024**2
SCHEMA = """
CREATE TABLE shards(sha256 TEXT PRIMARY KEY, name TEXT, records INTEGER);
CREATE TABLE items(rid BLOB UNIQUE NOT NULL, title TEXT, author TEXT, year TEXT,
 lang TEXT, format TEXT, content_type TEXT, filesize INTEGER, paths TEXT, doi TEXT, scimag_id INTEGER);
CREATE TABLE dois(doi TEXT COLLATE NOCASE, item INTEGER, PRIMARY KEY(doi,item)) WITHOUT ROWID;
CREATE TABLE releases(path TEXT UNIQUE NOT NULL);
CREATE VIRTUAL TABLE terms USING fts5(title,author,content='items',
 tokenize='unicode61 remove_diacritics 2',detail=column,columnsize=0);
"""


@contextmanager
def opened_source(path: Path) -> Generator[tuple[IO[bytes], str, os.stat_result], None, None]:
    """Keep checksumming and decoding on the same local file descriptor."""
    with path.open("rb") as source:
        before = os.fstat(source.fileno())
        digest = hashlib.file_digest(source, "sha256").hexdigest()
        source.seek(0)
        yield source, digest, before


def unchanged_source(source: IO[bytes], before: os.stat_result) -> bool:
    after = os.fstat(source.fileno())
    return (before.st_size, before.st_mtime_ns, before.st_ctime_ns) == (
        after.st_size, after.st_mtime_ns, after.st_ctime_ns,
    )


class ReadableBytes(Protocol):
    """A source that supports bounded byte reads, even if it cannot seek."""

    def read(self, size: int, /) -> bytes: ...


class MetadataStream(ReadableBytes, Protocol):
    """The additional line reads required by metadata decoding."""

    def readline(self, size: int, /) -> bytes: ...


def decode_rows(stream: MetadataStream, max_record_bytes: int):
    """JSONL is bounded per decoded record. Small fixture arrays are bounded in total."""
    if max_record_bytes < 1:
        raise ValueError("max_record_bytes must be positive")
    first = True
    while line := stream.readline(max_record_bytes + 1):
        if len(line) > max_record_bytes:
            raise ValueError(f"Metadata record exceeds {max_record_bytes} bytes")
        if not line.strip():
            continue
        if first and line.lstrip().startswith(b"["):
            rest = stream.read(max_record_bytes + 1 - len(line))
            if len(line) + len(rest) > max_record_bytes:
                raise ValueError(f"Metadata fixture array exceeds {max_record_bytes} bytes")
            yield from json.loads(line + rest)
            return
        first = False
        yield loads(line)


def rows(path: Path, max_record_bytes: int = MAX_RECORD_BYTES):
    with path.open("rb") as source, decoded(source, path) as stream:
        yield from decode_rows(stream, max_record_bytes)


@contextmanager
def decoded(source: IO[bytes], path: Path):
    if path.suffix != ".gz":
        yield source
        return
    with gzip.GzipFile(fileobj=source, mode="rb") as stream:
        yield stream


Record = Mapping[str, object]


def _is_record(value: object) -> TypeGuard[Record]:
    return isinstance(value, dict) and all(isinstance(key, str) for key in value)


def _record(value: object) -> Record:
    if not _is_record(value):
        raise ValueError("Expected a metadata object with text keys")
    return value


def _members(value: object) -> Iterator[object]:
    if not isinstance(value, Iterable):
        raise TypeError("Expected a metadata sequence")
    for member in value:
        yield member


def values(value: object) -> Sequence[object]:
    if not value:
        return []
    return value if isinstance(value, list) else [value]


def _are_strings(parts: Sequence[object]) -> TypeGuard[Sequence[str]]:
    return all(isinstance(part, str) for part in parts)


def text_values(value: object) -> Sequence[str]:
    parts = values(value)
    if not _are_strings(parts):
        raise TypeError("Expected text values in metadata")
    return parts


def release_paths(src: Record, data: Record) -> Iterator[Record]:
    records: object = []
    for key in (
        "additional_SLOW_DATA_IMPORTS_FOR_DUMPS",
        "additional_SLOW_DATA_IMPORTS",
        "additional",
    ):
        records = _record(src.get(key) or {}).get("torrent_paths") or []
        if records:
            break
    if not records:
        records = src.get("torrent_paths") or data.get("torrent_paths") or []
    if not records:
        records = values(_record(data.get("classifications_unified") or {}).get("torrent"))
    for value in _members(records):
        candidate = {"torrent_path": value} if isinstance(value, str) else _record(value)
        if candidate.get("torrent_path"):
            yield candidate


def source_links(src: Record, rid: str | bytes) -> tuple[int | None, dict[str, set[str]]]:
    """Bind release-specific identifiers only to their verified source hash."""
    scimag: set[int] = set()
    files: dict[str, set[str]] = {}
    if not isinstance(rid, bytes):
        return None, files
    digest = rid.hex()
    for item in _members(src.get("source_records") or ()):
        row = _record(item)
        kind = row.get("source_type") or ""
        record = _record(row.get("source_record") or {})
        identified = record.get("md5") or (
            record.get("requested_value")
            if record.get("requested_key") == "md5"
            else None
        )
        if not isinstance(identified, str) or identified.lower() != digest:
            continue
        # File references are stored in different source-specific shapes.
        # The parent must match this MD5 and no child may contradict it.
        children = [record.get(k) for k in ("aac_file", "aa_ia_file", "duxiu_file")]
        if kind == "aac_upload":
            children.extend(_members(record.get("files") or []))
        for child in children:
            if not isinstance(child, dict):
                continue
            fields = _record(child)
            folder, aacid = fields.get("data_folder"), fields.get("aacid")
            if not folder or not aacid:
                continue
            md5 = fields.get("md5") or _record(fields.get("metadata") or {}).get("md5")
            if md5 and str(md5).lower() != digest:
                continue
            if not isinstance(folder, str) or not isinstance(aacid, str):
                raise TypeError("Expected text file reference fields")
            release = folder.rsplit("/", 1)[-1].removesuffix(".torrent") + ".torrent"
            files.setdefault(release, set()).add(aacid)
        if kind == "lgli_file":
            number = record.get("scimag_id")
            if number and str(number).isdigit() and 0 < int(str(number)) < 2**63:
                scimag.add(int(str(number)))
        if not isinstance(kind, str):
            raise TypeError("Expected a text source type")
        if (
            kind.startswith("aac_")
            and record.get("file_aacid")
            and record.get("file_data_folder")
        ):
            folder = record["file_data_folder"]
            aacid = record["file_aacid"]
            if not isinstance(folder, str) or not isinstance(aacid, str):
                raise TypeError("Expected text release reference fields")
            name = folder.rsplit("/", 1)[-1].removesuffix(".torrent") + ".torrent"
            files.setdefault(name, set()).add(aacid)
    return (next(iter(scimag)) if len(scimag) == 1 else None), files


def record_key(key: str) -> bytes | str:
    if re.fullmatch(r"(?:md5:)?[a-f0-9]{32}", key, re.I):
        return bytes.fromhex(key[-32:])
    if key.lower().startswith("doi:"):
        return key.lower()
    return key


def ingest(db: sqlite3.Connection, path: Path, max_record_bytes: int = MAX_RECORD_BYTES) -> int:
    with opened_source(path) as opened:
        return ingest_source(db, path, opened, max_record_bytes)


def ingest_source(db: sqlite3.Connection, path: Path,
                  opened: tuple[IO[bytes], str, os.stat_result], max_record_bytes: int) -> int:
    source, digest, before = opened
    with decoded(source, path) as stream:
        return ingest_records(
            db, path, digest, decode_rows(stream, max_record_bytes),
            lambda: verify_unchanged(source, before),
        )


def verify_unchanged(source: IO[bytes], before: os.stat_result) -> None:
    if not unchanged_source(source, before):
        raise ValueError("Metadata input changed during import")


def ingest_records(db: sqlite3.Connection, path: Path, digest: str,
                   records: Iterable[object], verify_source: Callable[[], None]) -> int:
    if db.execute("SELECT 1 FROM shards WHERE sha256=?", (digest,)).fetchone():
        return 0
    releases = {
        name: key for key, name in db.execute("SELECT rowid,path FROM releases")
    }
    count = 0
    with db:
        for raw in records:
            if not _is_record(raw):
                raise ValueError("Metadata record must be an object")
            src = raw.get("_source", raw)
            if not _is_record(src):
                raise ValueError("Metadata record lacks file_unified_data")
            data = src.get("file_unified_data")
            if not _is_record(data):
                raise ValueError("Metadata record lacks file_unified_data")
            key = src.get("id") or raw.get("_id")
            if not key:
                raise ValueError("Missing Anna's Archive ID")
            if not isinstance(key, str):
                raise TypeError("Metadata ID must be text")
            rid = record_key(key)
            scimag_id, aac_files = source_links(src, rid)
            paths = []
            for entry in release_paths(src, data):
                name = entry["torrent_path"]
                if not isinstance(name, str):
                    raise TypeError("Torrent path must be text")
                if name not in releases:
                    releases[name] = db.execute(
                        "INSERT INTO releases VALUES(?)", (name,)
                    ).lastrowid
                extra = {
                    k: v
                    for k, v in entry.items()
                    if k
                    not in ("torrent_path", "collection", "file_level1", "file_level2")
                }
                parts = [
                    releases[name],
                    entry.get("collection", ""),
                    entry.get("file_level1", ""),
                    entry.get("file_level2", ""),
                ]
                if not parts[2] and aac_files:
                    candidates = aac_files.get(name.rsplit("/", 1)[-1], ())
                    if len(candidates) == 1:
                        parts[2] = next(iter(candidates))
                if extra:
                    parts.append(extra)
                paths.append(parts)
            title = data.get("title_best") or ""
            author = data.get("author_best") or ""
            lang = ",".join(
                text_values(
                    data.get("most_likely_language_codes") or data.get("language_codes")
                )
            )
            dois = text_values(_record(data.get("identifiers_unified") or {}).get("doi"))
            if key.lower().startswith("doi:"):
                dois = [key[4:], *dois]
            entry = db.execute(
                """INSERT INTO items VALUES(?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(rid) DO NOTHING""",
                (
                    rid,
                    title,
                    author,
                    data.get("year_best"),
                    lang,
                    data.get("extension_best"),
                    data.get("content_type_best"),
                    data.get("filesize_best"),
                    json.dumps(paths, ensure_ascii=False, separators=(",", ":"))
                    if paths
                    else None,
                    dois[0] if dois else None,
                    scimag_id,
                ),
            )
            if not entry.rowcount:
                continue
            item = entry.lastrowid
            db.execute(
                "INSERT INTO terms(rowid,title,author) VALUES(?,?,?)",
                (item, title, author),
            )
            for doi in dois:
                db.execute(
                    "INSERT OR IGNORE INTO dois VALUES(?,?)",
                    (doi.strip().lower(), item),
                )
            count += 1
            if count % 100000 == 0:
                print(path.name, count, "new records pending commit", flush=True)
        verify_source()
        if not count and not db.execute("SELECT 1 FROM items LIMIT 1").fetchone():
            raise ValueError("No records found")
        db.execute("INSERT INTO shards VALUES(?,?,?)", (digest, path.name, count))
    return count


def databases():
    if DB.exists():
        yield DB
    yield from sorted(DB.parent.glob(DB.name + ".*.db"))


def check_shard_name(path: Path) -> None:
    if not re.fullmatch(r"aarecords(?:_journals)?__\d+\.json\.gz", path.name):
        raise ValueError("Unknown native export")


def import_shard(path: Path, *, expected_sha256: str | None = None,
                 max_record_bytes: int = MAX_RECORD_BYTES, max_db_bytes: int | None = None,
                 min_free_bytes: int = 0) -> int:
    """Build one immutable local shard; never delete the caller's input."""
    check_shard_name(path)
    with opened_source(path) as opened:
        _, digest, _ = opened
        if expected_sha256 is not None and digest != expected_sha256.lower():
            raise ValueError("Metadata SHA-256 does not match")
        return build_shard(
            path, digest, max_db_bytes, min_free_bytes,
            lambda db: ingest_source(db, path, opened, max_record_bytes),
        )


class HashingReader(io.RawIOBase):
    """A forward-only compressed-byte reader for GzipFile."""
    def __init__(self, stream: ReadableBytes) -> None:
        super().__init__()
        self.source = stream
        self.hash = hashlib.sha256()

    def readable(self) -> bool:
        return True

    def read(self, size: int = -1) -> bytes:
        if size < 0:
            raise ValueError("Unbounded read is not supported")
        chunk = self.source.read(size)
        self.hash.update(chunk)
        return chunk


def import_stream(stream: ReadableBytes, name: str, *, expected_sha256: str | None,
                  max_db_bytes: int | None, max_record_bytes: int = MAX_RECORD_BYTES,
                  min_free_bytes: int = 0) -> int:
    """Authenticate a forward-only gzip input before the checked database is published."""
    path = Path(name)
    if path.name != name:
        raise ValueError("Stream shard name must be a basename")
    check_shard_name(path)
    if not expected_sha256 or not re.fullmatch(r"[0-9a-fA-F]{64}", expected_sha256):
        raise ValueError("Streaming requires a complete expected SHA-256")
    if max_db_bytes is None:
        raise ValueError("Streaming requires a database-byte limit")
    digest = expected_sha256.lower()
    source = HashingReader(stream)

    def verify_source() -> None:
        if source.hash.hexdigest() != digest:
            raise ValueError("Metadata SHA-256 does not match")

    def ingest(db: sqlite3.Connection) -> int:
        # Use the stdlib here: the forward-only read contract does not
        # depend on how an optional accelerator implements seeking.
        with standard_gzip.GzipFile(fileobj=source, mode="rb") as parsed:
            return ingest_records(
                db, path, digest, decode_rows(parsed, max_record_bytes),
                verify_source,
            )

    return build_shard(path, digest, max_db_bytes, min_free_bytes, ingest)


def build_shard(path: Path, digest: str, max_db_bytes: int | None, min_free_bytes: int,
                ingest: Callable[[sqlite3.Connection], int]) -> int:
    if (max_db_bytes is not None and max_db_bytes <= 0) or min_free_bytes < 0:
        raise ValueError("Invalid database budget or free reserve")
    if min_free_bytes and max_db_bytes is None:
        raise ValueError("A free-space reserve requires a database-byte limit")
    if published_digest(path.name, digest):
        return 0
    dest = DB if not DB.exists() else DB.with_name(DB.name + "." + path.name + ".db")

    def build(db: sqlite3.Connection) -> int:
        db.executescript(SCHEMA)
        count = ingest(db)
        db.execute("INSERT INTO terms(terms,rank) VALUES('integrity-check',1)")
        return count

    return publish_database(dest, max_db_bytes, min_free_bytes, build)


def publish_database(dest: Path, max_db_bytes: int | None, min_free_bytes: int,
                     build: Callable[[sqlite3.Connection], int],
                     page_size: int | None = None) -> int:
    """Build and verify privately on the destination volume, then link without replacement."""
    def check_space(required: int) -> None:
        if required and shutil.disk_usage(dest.parent).free < required:
            raise OSError("Insufficient free space for database limit and free reserve")

    check_space((max_db_bytes or 0) + min_free_bytes)
    with tempfile.TemporaryDirectory(dir=dest.parent, prefix=f".{dest.name}.build-") as folder:
        target = Path(folder) / "build.db"
        with closing(sqlite3.connect(target)) as db:
            db.executescript("PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; PRAGMA cache_size=-393216;")
            if page_size is not None:
                if type(page_size) is not int or page_size < 512:
                    raise ValueError("Invalid SQLite page size")
                db.execute(f"PRAGMA page_size={page_size}")
            if max_db_bytes is not None:
                effective_page_size = db.execute("PRAGMA page_size").fetchone()[0]
                pages = max_db_bytes // effective_page_size
                if not pages:
                    raise ValueError("Database budget cannot hold even one SQLite page")
                effective = db.execute(f"PRAGMA max_page_count={pages}").fetchone()[0]
                if effective > pages:
                    raise ValueError("SQLite could not enforce database-byte limit")
            try:
                count = build(db)
                db.commit()
            except sqlite3.Error as exc:
                if max_db_bytes is not None and exc.sqlite_errorcode == sqlite3.SQLITE_FULL:
                    raise OSError("Shard hit SQLite database-byte limit or filesystem full") from exc
                raise
        if max_db_bytes is not None and target.stat().st_size > max_db_bytes:
            raise OSError("SQLite output exceeded its database-byte limit")
        check_space(min_free_bytes)
        with target.open("rb") as output:
            os.fsync(output.fileno())
        # The staging directory shares the destination filesystem. A hard link
        # publishes without a second database copy or replacing a prior shard.
        os.link(target, dest)
        dir_fd = os.open(dest.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    return count


def published_digest(name: str, digest: str) -> bool:
    for path in databases():
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            match = db.execute(
                "SELECT sha256 FROM shards WHERE name=? OR sha256=?", (name, digest),
            ).fetchall()
            if match:
                if any(row[0] != digest for row in match):
                    raise ValueError(f"Different metadata is already published for {name}")
                return True
    return False


def add(path: str | os.PathLike[str]) -> int:
    path = Path(path)
    if DB.exists():
        with closing(sqlite3.connect(DB, timeout=60)) as db:
            db.execute("PRAGMA cache_size=-131072")
            return ingest(db, path)
    with tempfile.TemporaryDirectory(dir=DB.parent) as folder:
        target = Path(folder) / "new.db"
        with closing(sqlite3.connect(target)) as db:
            db.executescript("PRAGMA cache_size=-131072;" + SCHEMA)
            count = ingest(db, path)
        os.link(target, DB)
        return count


class IndexRow(Protocol):
    def __getitem__(self, key: str, /) -> object: ...


def hit(db: sqlite3.Connection, row: IndexRow) -> dict[str, object]:
    rid = row["rid"]
    md5 = rid.hex() if isinstance(rid, bytes) else ""
    if md5:
        rid = "md5:" + md5
    paths = []
    raw_paths = row["paths"] or "[]"
    if not isinstance(raw_paths, str | bytes | bytearray):
        raise TypeError("Catalog paths must contain JSON text")
    for num, collection, first, second, *other in json.loads(raw_paths):
        path = db.execute("SELECT path FROM releases WHERE rowid=?", (num,)).fetchone()[
            0
        ]
        paths.append(
            dict(
                torrent_path=path,
                collection=collection,
                file_level1=first,
                file_level2=second,
                **(other[0] if other else {}),
            )
        )
    return {
        **{
            k: row[k] or ""
            for k in (
                "title",
                "author",
                "lang",
                "format",
                "content_type",
                "year",
                "filesize",
            )
        },
        "source_id": rid,
        "record_id": rid,
        "md5": md5,
        "doi": row["doi"] or "",
        "torrent_paths": paths,
        "scimag_id": row["scimag_id"],
    }


def search(q: str = "", title: str = "", author: str = "", offset: int = 0,
           limit: int = 40) -> list[dict[str, object]]:
    result = []
    for path in databases():
        amount = limit + offset - len(result) if limit >= 0 else -1
        result.extend(_query(path, q, title, author, 0, amount))
        if limit >= 0 and len(result) >= limit + offset:
            break
    return result[offset:] if limit < 0 else result[offset : offset + limit]


def _query(path: Path, q: str, title: str, author: str, offset: int, limit: int) -> list[dict[str, object]]:
    term = q.strip()
    clauses: list[str] = []
    params: list[str | bytes | int] = []
    doi = re.sub(r"^(?:https?://(?:dx\.)?doi\.org/|doi:)", "", term, flags=re.I)
    if re.fullmatch(r"10\.\d{4,9}/\S+", doi):
        clauses.append("items.rowid IN (SELECT item FROM dois WHERE doi=?)")
        params.append(doi.lower())
        term = ""
    elif re.fullmatch(r"(?:md5:)?[a-f0-9]{32}|[a-z0-9_]+:\S+", term, re.I):
        clauses.append("rid=?")
        params.append(record_key(term))
        term = ""
    expression = match_expression(term, title, author)
    if expression:
        clauses.append(
            "items.rowid IN (SELECT rowid FROM terms WHERE terms MATCH ? LIMIT ? OFFSET ?)"
        )
        if len(clauses) > 1:
            params.extend([expression, -1, 0])
        else:
            params.extend([expression, limit, offset])
            offset = 0
    if not clauses:
        return []
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        rows = db.execute(
            "SELECT * FROM items WHERE " + " AND ".join(clauses) + " LIMIT ? OFFSET ?",
            [*params, limit, offset],
        )
        return [hit(db, row) for row in rows]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    sub.add_parser("import").add_argument("files", nargs="+", type=Path)
    sealed = sub.add_parser("import-shard", help="Import one local gzip shard without downloading")
    sealed.add_argument("file", type=Path)
    sealed.add_argument("--database", type=Path, help="New or existing catalog path")
    sealed.add_argument("--sha256", help="Require this compressed input digest")
    sealed.add_argument("--max-record-bytes", type=int, default=MAX_RECORD_BYTES)
    sealed.add_argument("--max-db-bytes", type=int, help="Ceiling for the new SQLite file; input and installed shards are separate")
    sealed.add_argument("--min-free-bytes", type=int, default=0, help="Free space to retain alongside the allocated database budget")
    stream = sub.add_parser("import-stream", help="Import a verified gzip stream from stdin, with no compressed file staging")
    stream.add_argument("name", help="Shard name, e.g. aarecords__0.json.gz")
    stream.add_argument("--database", type=Path)
    stream.add_argument("--sha256", required=True)
    stream.add_argument("--max-db-bytes", type=int, required=True)
    stream.add_argument("--max-record-bytes", type=int, default=MAX_RECORD_BYTES)
    stream.add_argument("--min-free-bytes", type=int, default=0)
    sub.add_parser("status")
    args = parser.parse_args()
    if args.action == "import":
        for path in args.files:
            print(path, add(path), "new records", flush=True)
    elif args.action in ("import-shard", "import-stream"):
        if args.database is not None:
            DB = args.database.absolute()
        budgets = dict(expected_sha256=args.sha256, max_record_bytes=args.max_record_bytes,
                       max_db_bytes=args.max_db_bytes, min_free_bytes=args.min_free_bytes)
        try:
            if args.action == "import-shard":
                count = import_shard(args.file, **budgets)
                name = args.file
            else:
                name = args.name
                count = import_stream(sys.stdin.buffer, name, **budgets)
        except (OSError, ValueError, EOFError, sqlite3.Error) as exc:
            parser.exit(1, f"{parser.prog}: {exc}\n")
        print(name, count, "new records", flush=True)
    else:
        for path in databases():
            with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
                for name, count in db.execute("SELECT name,records FROM shards"):
                    print(name, count)
