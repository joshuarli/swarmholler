"""Read-only research index for the three bounded metadata prefixes."""

from collections.abc import Iterator
from compression import zstd
from contextlib import closing
from itertools import batched
import json
from pathlib import Path
import sqlite3

from catalog_query import query_tokens
from catalog_types import object_fields
from metadata import Coordinate, Core, DISPLAY, FIELDS, LOOKUP
import metadata_core as core

ROWS = 32
DICT_SIZE = 65536
CHUNK = 128
DISPLAY_KEYS = sorted(DISPLAY - {"content_type_additional"})
SEARCH_KEYS = sorted(LOOKUP - {"search_" + name for name in FIELDS})
COLUMNS = {"title": 1, "author": 2, "": 3}
OPTIONS: dict[int, int] = {zstd.CompressionParameter.compression_level: 15,
                           zstd.CompressionParameter.checksum_flag: 1}
SCHEMA = """
PRAGMA user_version=2;
CREATE TABLE header(family TEXT PRIMARY KEY, source TEXT NOT NULL, rows_per_block INTEGER NOT NULL,
                    dictionary BLOB NOT NULL) WITHOUT ROWID;
CREATE TABLE display(number INTEGER PRIMARY KEY, data BLOB NOT NULL);
CREATE TABLE chunks(bits INTEGER, high BLOB, data BLOB NOT NULL,
                    PRIMARY KEY(bits,high)) WITHOUT ROWID;
"""


def unpack(frame: bytes, dictionary: zstd.ZstdDict | None = None) -> bytes:
    decoder = zstd.ZstdDecompressor(zstd_dict=dictionary,
        options={zstd.DecompressionParameter.window_log_max: 23})
    data = decoder.decompress(frame, core.BLOCK_LIMIT + 1)
    if not decoder.eof or decoder.unused_data or len(data) > core.BLOCK_LIMIT:
        raise ValueError("Invalid compact frame")
    return data


def factor(raw: bytes) -> bytes:
    """Use positional fields only when the entire source shape and aliases agree."""
    rid, display, search, ids = json.loads(raw)
    if (list(display) != DISPLAY_KEYS or search.keys() != LOOKUP
            or ids.get("aarecord_id") != [rid]
            or any(not isinstance(display[k + "_best"], str)
                   or display[k + "_best"] != search["search_" + k] for k in FIELDS)):
        return raw
    del ids["aarecord_id"]
    scheme, sep, value = rid.partition(":")
    alias = bool(sep and ids.get(scheme) == [value])
    if alias:
        del ids[scheme]
    return json.dumps([rid, list(display.values()), [search[k] for k in SEARCH_KEYS], alias, ids],
                      ensure_ascii=False, separators=(",", ":")).encode()


def expand(origin: Coordinate, raw: bytes) -> Core:
    record = json.loads(raw)
    if len(record) == 4:
        return core.decode(origin, raw)
    rid, values, extra, alias, identifiers = record
    if not isinstance(rid, str) or not rid or not isinstance(alias, bool):
        raise ValueError("Incorrect record identity")
    fields = dict(zip(DISPLAY_KEYS, values, strict=True))
    search = dict(zip(SEARCH_KEYS, extra, strict=True))
    search.update(("search_" + k, fields[k + "_best"]) for k in FIELDS)
    ids = object_fields(identifiers)
    ids["aarecord_id"] = [rid]
    if alias:
        scheme, _, value = rid.partition(":")
        ids[scheme] = [value]
    return Core(origin, rid, fields, search, ids)


def encode(items: dict[int, int], bits: int) -> bytes:
    """Positive gaps leave zero available as the posting-list terminator."""
    previous = 0
    data = bytearray()
    for line, mask in sorted(items.items()):
        if not previous < line <= core.PREFIX_ROWS or not 0 < mask < 1 << bits:
            raise ValueError("Invalid posting")
        n = ((line - previous - 1) << bits) | mask
        while n >= 128:
            data.append((n & 127) | 128)
            n >>= 7
        data.append(n)
        previous = line
    return bytes(data)


def postings(data: bytes, bits: int) -> Iterator[tuple[int, int]]:
    line = n = shift = 0
    for byte in data:
        n |= (byte & 127) << shift
        if byte >= 128:
            shift += 7
            if shift > 14:
                raise ValueError("Posting overflow")
            continue
        line += (n >> bits) + 1
        mask = n & ((1 << bits) - 1)
        if not byte or not mask or line > core.PREFIX_ROWS:
            raise ValueError("Invalid posting")
        yield line, mask
        n = shift = 0
    if shift or not line:
        raise ValueError("Incomplete posting")


def entries(frame: bytes) -> Iterator[tuple[bytes, bytes]]:
    fields = iter(unpack(frame).split(b"\0"))
    yield from zip(fields, fields, strict=True)


def index(source: sqlite3.Connection, bits: int) -> dict[bytes, dict[int, int]]:
    result: dict[bytes, dict[int, int]] = {}

    def add(key: str, line: int, mask: int) -> None:
        if not key or "\0" in key:
            raise ValueError("Unsupported empty or NUL key")
        items = result.setdefault(key.encode(), {})
        items[line] = items.get(line, 0) | mask

    if bits == 2:
        source.execute("CREATE VIRTUAL TABLE IF NOT EXISTS temp.words USING fts5vocab(main,terms,instance)")
        for term, line, column in source.execute("SELECT term,doc,col FROM words"):
            add(term, line, COLUMNS[column])
    else:
        for scheme, value, line in source.execute("SELECT * FROM claims"):
            if scheme == "id":
                add(value, line, 1)
            elif scheme == "claim:aarecord_id":
                add(value, line, 2)
            else:
                name = scheme.removeprefix("claim:")
                if ":" in name:
                    raise ValueError("Ambiguous scheme")
                add(name + ":" + value, line, 4)
    return result


def build(source: sqlite3.Connection, db: sqlite3.Connection, prefix: core.Prefix,
          rows_per_block: int = ROWS, keys_per_chunk: int = CHUNK) -> dict[str, int]:
    core.receipt(source, prefix)
    db.executescript(SCHEMA)
    rows = [factor(row) for number in range((core.PREFIX_ROWS + core.BLOCK_ROWS - 1) // core.BLOCK_ROWS)
            for row in core.block(source, number)]
    dictionary = zstd.train_dict(rows[::3], DICT_SIZE)
    db.execute("INSERT INTO header VALUES(?,?,?,?)",
               (prefix.key, prefix.sha256, rows_per_block, dictionary.dict_content))
    control = 0
    shared = len(dictionary.dict_content)
    for number, batch in enumerate(batched(rows, rows_per_block)):
        raw = b"\n".join(batch)
        frame = zstd.compress(raw, options=OPTIONS, zstd_dict=dictionary)
        shared += len(frame)
        control += len(zstd.compress(raw, options=OPTIONS))
        db.execute("INSERT INTO display VALUES(?,?)", (number, frame))
    sizes = dict(display_shared=shared, display_plain=control)
    for bits, name in ((2, "text"), (3, "exact")):
        keys = index(source, bits)
        total = 0
        for group in batched(sorted(keys), keys_per_chunk):
            data = b"\0".join(field for key in group for field in (key, encode(keys[key], bits)))
            frame = zstd.compress(data, options=OPTIONS)
            db.execute("INSERT INTO chunks VALUES(?,?,?)", (bits, group[-1], frame))
            total += len(frame)
        sizes[name] = total
    db.commit()
    db.execute("PRAGMA page_size=1024")
    db.execute("VACUUM")
    return sizes


def header(db: sqlite3.Connection, prefix: core.Prefix) -> tuple[int, zstd.ZstdDict]:
    if db.execute("PRAGMA user_version").fetchone() != (2,):
        raise ValueError("Unsupported index version")
    row = db.execute("SELECT rows_per_block,dictionary FROM header WHERE family=? AND source=? AND length(dictionary)<=?",
                     (prefix.key, prefix.sha256, DICT_SIZE)).fetchone()
    if row is None or not isinstance(row[0], int) or not 1 <= row[0] <= 128:
        raise ValueError("Incorrect compact source")
    return row[0], zstd.ZstdDict(row[1])


def display(db: sqlite3.Connection, dictionary: zstd.ZstdDict, number: int) -> list[bytes]:
    row = db.execute("SELECT data FROM display WHERE number=?", (number,)).fetchone()
    if row is None:
        raise ValueError("Missing display block")
    return unpack(row[0], dictionary).split(b"\n")


def lookup(db: sqlite3.Connection, bits: int, key: bytes, mask: int, prefix: bool = False) -> set[int]:
    hits: set[int] = set()
    for high, frame in db.execute("SELECT high,data FROM chunks WHERE bits=? AND high>=? ORDER BY high",
                                  (bits, key)):
        for term, data in entries(frame):
            if term < key:
                continue
            if term != key and not (prefix and term.startswith(key)):
                return hits
            hits.update(line for line, flags in postings(data, bits) if flags & mask)
        if not prefix or not high.startswith(key):
            break
    return hits


def tokens(term: str, title: str, author: str) -> list[tuple[bytes, int, bool]]:
    clauses = list(query_tokens(term, title, author))
    if all(word.isascii() for _, word, _ in clauses):
        return [(word.lower().encode(), COLUMNS[column], prefix) for column, word, prefix in clauses]
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript("""
            CREATE VIRTUAL TABLE input USING fts5(token,tokenize='unicode61 remove_diacritics 2');
            CREATE VIRTUAL TABLE normalized USING fts5vocab(input,instance);
        """)
        db.executemany("INSERT INTO input(token) VALUES(?)", ((word,) for _, word, _ in clauses))
        return [(word.encode(), COLUMNS[clauses[i-1][0]], clauses[i-1][2])
                for word, i in db.execute("SELECT term,doc FROM normalized ORDER BY doc,offset")]


def search(root: Path, q: str = "", title: str = "", author: str = "",
           offset: int = 0, limit: int = 40) -> list[dict[str, object]]:
    segments = [(root.absolute() / (f + ".db"), core.pinned(f)) for f in core.FAMILIES]
    return search_segments(segments, q, title, author, offset, limit)


def search_segments(segments: list[tuple[Path, core.Prefix]], q: str, title: str, author: str,
                    offset: int, limit: int) -> list[dict[str, object]]:
    if min(offset, limit) < 0:
        raise ValueError("Expected nonnegative pagination")
    if not limit:
        return []
    term, exact = core.query_parts(q)
    clauses = tokens(term, title, author)
    results: list[dict[str, object]] = []
    for path, source in segments:
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, core.BLOCK_LIMIT * 2)
            rows_per_block, dictionary = header(db, source)
            lines = None
            if exact:
                value, scheme, suffix = exact
                lines = lookup(db, 3, value.encode(), 5)
                if scheme == "claim:aarecord_id":
                    lines.update(lookup(db, 3, suffix.encode(), 2))
            for key, mask, prefix in clauses:
                if lines is not None and not lines:
                    break
                current = lookup(db, 2, key, mask, prefix)
                lines = current if lines is None else lines & current
            number = -1
            batch: list[bytes] = []
            for line in sorted(lines or ()):
                if offset:
                    offset -= 1
                    continue
                index_no, local = divmod(line - 1, rows_per_block)
                if number != index_no:
                    batch = display(db, dictionary, index_no)
                    number = index_no
                results.append(core.hit(expand(source.origin(line), batch[local])))
                if len(results) == limit:
                    return results
    return results


def verify(source: sqlite3.Connection, db: sqlite3.Connection, prefix: core.Prefix) -> dict[str, int]:
    core.receipt(source, prefix)
    rows_per_block, dictionary = header(db, prefix)
    if db.execute("PRAGMA integrity_check").fetchone() != ("ok",):
        raise ValueError("SQLite integrity failure")
    reference = (raw for i in range((core.PREFIX_ROWS + core.BLOCK_ROWS - 1) // core.BLOCK_ROWS)
                 for raw in core.block(source, i))
    line = 0
    for number in range((core.PREFIX_ROWS + rows_per_block - 1) // rows_per_block):
        rows = display(db, dictionary, number)
        if len(rows) != min(rows_per_block, core.PREFIX_ROWS - number * rows_per_block):
            raise ValueError("Incorrect display block length")
        for raw in rows:
            line += 1
            origin = prefix.origin(line)
            if expand(origin, raw) != core.decode(origin, next(reference)):
                raise ValueError(f"Display mismatch at {origin}")
    counts = {"display": line}
    source.execute("CREATE VIRTUAL TABLE IF NOT EXISTS temp.words USING fts5vocab(main,terms,instance)")
    for bits, name in ((2, "text"), (3, "exact")):
        expected: set[tuple[str, str, int]] = set(source.execute(
            "SELECT col,term,doc FROM words" if bits == 2 else "SELECT * FROM claims"))
        counts[name] = len(expected)
        previous = b""
        for high, frame in db.execute("SELECT high,data FROM chunks WHERE bits=? ORDER BY high", (bits,)):
            for key, data in entries(frame):
                if key <= previous:
                    raise ValueError("Invalid dictionary order")
                previous = key
                value = key.decode()
                for item, mask in postings(data, bits):
                    if bits == 2:
                        if mask & 1:
                            expected.remove(("title", value, item))
                        if mask & 2:
                            expected.remove(("author", value, item))
                    else:
                        if mask & 1:
                            expected.remove(("id", value, item))
                        if mask & 2:
                            expected.remove(("claim:aarecord_id", value, item))
                        if mask & 4:
                            scheme, _, suffix = value.partition(":")
                            expected.remove(("claim:" + scheme, suffix, item))
            if high != previous:
                raise ValueError("Incorrect dictionary boundary")
        if expected:
            raise ValueError("Incomplete postings")
    return counts
