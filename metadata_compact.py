"""Compact SQLite metadata segments with direct bounded streaming construction."""

from collections.abc import Callable, Iterable, Iterator, Sequence
from compression import zstd
from contextlib import ExitStack, closing
import gzip as standard_gzip
import heapq
import json
from pathlib import Path
import sqlite3
import tempfile
from typing import IO, cast

from catalog_query import query_tokens
from catalog_types import object_fields
from metadata import Coordinate, Core, DISPLAY, FIELDS, LOOKUP, TECHNICAL
import metadata_core as core
from native_aa import HashingReader, MAX_RECORD_BYTES, ReadableBytes, publish_database

ROWS = 32
DICT_SIZE = 65536
CHUNK = 1024
CHUNK_BYTES = 4 << 20
RUN_BLOCK_BYTES = 256 << 10
RUN_OPTIONS: dict[int, int] = {zstd.CompressionParameter.compression_level: 3}
MERGE_FANIN = 32
MAX_PENDING = 250_000
TEXT_BATCH_ROWS = 4096
TEXT_BATCH_BYTES = 16 << 20
TRAIN_ROWS = 10_000
TRAIN_BYTES = 32 << 20
PROGRESS_ROWS = 100_000
DISPLAY_KEYS = sorted(DISPLAY - {"content_type_additional"})
SEARCH_KEYS = sorted(LOOKUP - {"search_" + name for name in FIELDS})
CORE_DISPLAY_KEYS = tuple(sorted(DISPLAY))
CORE_LOOKUP_KEYS = tuple(sorted(LOOKUP))
COLUMNS = {"title": 1, "author": 2, "": 3}
OPTIONS: dict[int, int] = {zstd.CompressionParameter.compression_level: 9,
                           zstd.CompressionParameter.checksum_flag: 1}
FTS_SCHEMA = """
CREATE VIRTUAL TABLE batch USING fts5(
    title,author,tokenize='unicode61 remove_diacritics 2',detail=column,columnsize=0)
"""
SCHEMA = """
PRAGMA user_version=3;
CREATE TABLE header(family TEXT PRIMARY KEY, source TEXT NOT NULL, rows INTEGER NOT NULL,
                    rows_per_block INTEGER NOT NULL, dictionary BLOB NOT NULL) WITHOUT ROWID;
CREATE TABLE display(number INTEGER PRIMARY KEY, data BLOB NOT NULL);
CREATE TABLE chunks(bits INTEGER, high BLOB, part INTEGER NOT NULL, data BLOB NOT NULL,
                    PRIMARY KEY(bits, high, part)) WITHOUT ROWID;
"""


def unpack(frame: bytes, dictionary: zstd.ZstdDict | None = None,
           limit: int | None = None) -> bytes:
    if limit is None:
        limit = core.BLOCK_LIMIT
    decoder = zstd.ZstdDecompressor(zstd_dict=dictionary,
        options={zstd.DecompressionParameter.window_log_max: 23})
    data = decoder.decompress(frame, limit + 1)
    if not decoder.eof or decoder.unused_data or len(data) > limit:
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


def factor_core(row: Core) -> bytes:
    rid, display, search, identifiers = row.record_id, row.display, row.search, row.identifiers
    if (list(display) == DISPLAY_KEYS and search.keys() == LOOKUP
            and identifiers.get("aarecord_id") == [rid]
            and all(isinstance(display[k + "_best"], str)
                    and display[k + "_best"] == search["search_" + k] for k in FIELDS)):
        ids = dict(identifiers)
        del ids["aarecord_id"]
        scheme, sep, value = rid.partition(":")
        alias = bool(sep and ids.get(scheme) == [value])
        if alias:
            del ids[scheme]
        return json.dumps([rid, [display[k] for k in DISPLAY_KEYS],
                           [search[k] for k in SEARCH_KEYS], alias, ids],
                          ensure_ascii=False, separators=(",", ":")).encode()
    return json.dumps([rid, display, search, identifiers],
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


def _write_varint(target: bytearray, value: int) -> None:
    if value < 0:
        raise ValueError("Negative varint")
    while value >= 128:
        target.append((value & 127) | 128)
        value >>= 7
    target.append(value)


def _encode_varint(value: int) -> bytes:
    result = bytearray()
    _write_varint(result, value)
    return bytes(result)


def _decode_varint(data: bytes, position: int) -> tuple[int, int]:
    value = shift = 0
    while True:
        if position >= len(data):
            raise ValueError("Truncated varint")
        byte = data[position]
        position += 1
        value |= (byte & 127) << shift
        if byte < 128:
            return value, position
        shift += 7
        if shift > 63:
            raise ValueError("Varint overflow")


def _read_varint(stream: IO[bytes]) -> int | None:
    value = shift = 0
    first = True
    while True:
        chunk = stream.read(1)
        if not chunk:
            if first:
                return None
            raise ValueError("Truncated varint")
        byte = chunk[0]
        first = False
        value |= (byte & 127) << shift
        if byte < 128:
            return value
        shift += 7
        if shift > 63:
            raise ValueError("Varint overflow")


def encode(items: dict[int, int], bits: int, rows: int = core.PREFIX_ROWS) -> bytes:
    """Positive gaps leave zero available as the posting-list terminator."""
    previous = 0
    data = bytearray()
    for line, mask in sorted(items.items()):
        if not previous < line <= rows or not 0 < mask < 1 << bits:
            raise ValueError("Invalid posting")
        n = ((line - previous - 1) << bits) | mask
        _write_varint(data, n)
        previous = line
    return bytes(data)


def postings(data: bytes, bits: int, rows: int = core.PREFIX_ROWS) -> Iterator[tuple[int, int]]:
    line = n = shift = 0
    for byte in data:
        n |= (byte & 127) << shift
        if byte >= 128:
            shift += 7
            if shift > 63:
                raise ValueError("Posting overflow")
            continue
        line += (n >> bits) + 1
        mask = n & ((1 << bits) - 1)
        if not byte or not mask or line > rows:
            raise ValueError("Invalid posting")
        yield line, mask
        n = shift = 0
    if shift or not line:
        raise ValueError("Incomplete posting")


def _encoded_parts(items: Iterable[tuple[int, int]], bits: int, rows: int,
                   limit: int) -> Iterator[bytes]:
    if limit < 1:
        raise ValueError("Invalid posting part limit")
    buffer = bytearray()
    previous = 0
    seen = False
    for line, mask in items:
        if not previous < line <= rows or not 0 < mask < 1 << bits:
            raise ValueError("Invalid posting")
        n = ((line - previous - 1) << bits) | mask
        temporary = bytearray()
        _write_varint(temporary, n)
        if buffer and len(buffer) + len(temporary) > limit:
            yield bytes(buffer)
            buffer.clear()
            previous = 0
            n = ((line - previous - 1) << bits) | mask
            temporary.clear()
            _write_varint(temporary, n)
        if len(temporary) > limit:
            raise ValueError("Posting exceeds chunk part limit")
        buffer.extend(temporary)
        previous = line
        seen = True
    if buffer:
        yield bytes(buffer)
    elif not seen:
        raise ValueError("Empty posting list")


def entries(frame: bytes, limit: int | None = None) -> Iterator[tuple[bytes, bytes]]:
    if limit is None:
        limit = CHUNK_BYTES
    fields = iter(unpack(frame, limit=limit).split(b"\0"))
    yield from zip(fields, fields, strict=True)


def header(db: sqlite3.Connection, prefix: core.Prefix) -> tuple[int, zstd.ZstdDict]:
    version = db.execute("PRAGMA user_version").fetchone()
    if version == (3,):
        row = db.execute(
            "SELECT rows,rows_per_block,dictionary FROM header "
            "WHERE family=? AND source=? AND length(dictionary)<=?",
            (prefix.key, prefix.sha256, DICT_SIZE)).fetchone()
        if row is None or row[0] != prefix.rows:
            raise ValueError("Incorrect compact source")
        if type(row[1]) is not int or not 1 <= row[1] <= 128:
            raise ValueError("Incorrect compact source")
        return row[1], zstd.ZstdDict(row[2])
    if version == (2,):
        if prefix.rows != core.PREFIX_ROWS:
            raise ValueError("Incorrect compact source")
        row = db.execute(
            "SELECT rows_per_block,dictionary FROM header "
            "WHERE family=? AND source=? AND length(dictionary)<=?",
            (prefix.key, prefix.sha256, DICT_SIZE)).fetchone()
        if row is None:
            raise ValueError("Incorrect compact source")
        if type(row[0]) is not int or not 1 <= row[0] <= 128:
            raise ValueError("Incorrect compact source")
        return row[0], zstd.ZstdDict(row[1])
    raise ValueError("Unsupported index version")


def display(db: sqlite3.Connection, dictionary: zstd.ZstdDict, number: int,
            expected_rows: int | None = None) -> list[bytes]:
    row = db.execute("SELECT data FROM display WHERE number=?", (number,)).fetchone()
    if row is None:
        raise ValueError("Missing display block")
    rows = unpack(row[0], dictionary).split(b"\n")
    if expected_rows is not None and len(rows) != expected_rows:
        raise ValueError("Incorrect display block length")
    return rows


def _chunk_rows(db: sqlite3.Connection, bits: int, key: bytes) -> Iterator[tuple[bytes, int, bytes]]:
    version = db.execute("PRAGMA user_version").fetchone()
    if version == (3,):
        rows = db.execute(
            "SELECT high,part,data FROM chunks WHERE bits=? AND high>=? ORDER BY high,part",
            (bits, key))
        for high, part, data in rows:
            if not isinstance(high, bytes) or type(part) is not int or not isinstance(data, bytes):
                raise ValueError("Invalid chunk directory")
            yield high, part, data
    elif version == (2,):
        rows = db.execute(
            "SELECT high,data FROM chunks WHERE bits=? AND high>=? ORDER BY high",
            (bits, key))
        for high, data in rows:
            if not isinstance(high, bytes) or not isinstance(data, bytes):
                raise ValueError("Invalid chunk directory")
            yield high, 0, data
    else:
        raise ValueError("Unsupported index version")


def _all_chunk_rows(db: sqlite3.Connection) -> Iterator[tuple[int, bytes, int, bytes]]:
    version = db.execute("PRAGMA user_version").fetchone()
    if version == (3,):
        rows = db.execute("SELECT bits,high,part,data FROM chunks ORDER BY bits,high,part")
        for bits, high, part, data in rows:
            if type(bits) is not int or not isinstance(high, bytes) or type(part) is not int or not isinstance(data, bytes):
                raise ValueError("Invalid chunk directory")
            yield bits, high, part, data
    elif version == (2,):
        rows = db.execute("SELECT bits,high,data FROM chunks ORDER BY bits,high")
        for bits, high, data in rows:
            if type(bits) is not int or not isinstance(high, bytes) or not isinstance(data, bytes):
                raise ValueError("Invalid chunk directory")
            yield bits, high, 0, data
    else:
        raise ValueError("Unsupported index version")


def lookup(db: sqlite3.Connection, bits: int, key: bytes, mask: int, rows: int,
           prefix: bool = False) -> set[int]:
    hits: set[int] = set()
    for high, _part, frame in _chunk_rows(db, bits, key):
        for term, data in entries(frame):
            if term < key:
                continue
            if term == key or (prefix and term.startswith(key)):
                hits.update(line for line, flags in postings(data, bits, rows) if flags & mask)
            else:
                return hits
        if not prefix and high != key:
            return hits
        if prefix and not high.startswith(key):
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
                lines = lookup(db, 3, value.encode(), 5, source.rows)
                if scheme == "claim:aarecord_id":
                    lines.update(lookup(db, 3, suffix.encode(), 2, source.rows))
            for key, mask, prefix in clauses:
                if lines is not None and not lines:
                    break
                current = lookup(db, 2, key, mask, source.rows, prefix)
                lines = current if lines is None else lines & current
            number = -1
            batch: list[bytes] = []
            for line in sorted(lines or ()):
                if offset:
                    offset -= 1
                    continue
                index_no, local = divmod(line - 1, rows_per_block)
                if number != index_no:
                    expected = min(rows_per_block, source.rows - index_no * rows_per_block)
                    batch = display(db, dictionary, index_no, expected)
                    number = index_no
                results.append(core.hit(expand(source.origin(line), batch[local])))
                if len(results) == limit:
                    return results
    return results


def _reference_rows(source: sqlite3.Connection, prefix: core.Prefix) -> Iterator[Core]:
    blocks = (prefix.rows + core.BLOCK_ROWS - 1) // core.BLOCK_ROWS
    for number in range(blocks):
        for line, raw in enumerate(core.block(source, number, prefix.rows),
                                   number * core.BLOCK_ROWS + 1):
            yield core.decode(prefix.origin(line), raw)


class _Scratch:
    def __init__(self, directory: Path, limit: int) -> None:
        self.directory = directory
        self.limit = limit
        self.bytes = 0
        self.counter = 0
        if limit < 1:
            raise ValueError("Scratch limit must be positive")

    def path(self, label: str) -> Path:
        self.counter += 1
        return self.directory / f"{label}-{self.counter:06d}.bin"

    def charge(self, amount: int) -> None:
        if self.bytes + amount > self.limit:
            raise OSError("Compact index scratch exceeds its limit")
        self.bytes += amount

    def remove(self, path: Path) -> None:
        size = path.stat().st_size if path.exists() else 0
        path.unlink(missing_ok=True)
        self.bytes -= size


class _RunWriter:
    def __init__(self, path: Path, scratch: _Scratch) -> None:
        self.path = path
        self.scratch = scratch
        self.file = path.open("xb")
        self.raw = bytearray()
        self.closed = False

    def add(self, bits: int, key: bytes, data: bytes) -> None:
        if bits not in (2, 3):
            raise ValueError("Invalid posting kind")
        record = bytearray([bits])
        _write_varint(record, len(key))
        record.extend(key)
        _write_varint(record, len(data))
        record.extend(data)
        if self.raw and len(self.raw) + len(record) > RUN_BLOCK_BYTES:
            self._flush()
        if len(record) > RUN_BLOCK_BYTES:
            if self.raw:
                self._flush()
            self._write_block(bytes(record))
        else:
            self.raw.extend(record)

    def _write_block(self, raw: bytes) -> None:
        frame = zstd.compress(raw, options=RUN_OPTIONS)
        prefix = bytearray()
        _write_varint(prefix, len(raw))
        _write_varint(prefix, len(frame))
        self.scratch.charge(len(prefix) + len(frame))
        self.file.write(prefix)
        self.file.write(frame)

    def _flush(self) -> None:
        if self.raw:
            self._write_block(bytes(self.raw))
            self.raw.clear()

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        try:
            self._flush()
        finally:
            self.file.close()


class _RunReader:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.file: IO[bytes] | None = None
        self.records: Iterator[tuple[int, bytes, bytes]] | None = None

    def __enter__(self) -> "_RunReader":
        self.file = self.path.open("rb")
        self.records = self._iter_records()
        return self

    def __exit__(self, *_args: object) -> None:
        if self.file is not None:
            self.file.close()

    def next(self) -> tuple[int, bytes, bytes] | None:
        if self.records is None:
            raise RuntimeError("Run reader is not open")
        return next(self.records, None)

    def _iter_records(self) -> Iterator[tuple[int, bytes, bytes]]:
        if self.file is None:
            raise RuntimeError("Run reader is not open")
        while True:
            raw_length = _read_varint(self.file)
            if raw_length is None:
                return
            compressed_length = _read_varint(self.file)
            if compressed_length is None:
                raise ValueError("Truncated run file")
            frame = self.file.read(compressed_length)
            if len(frame) != compressed_length:
                raise ValueError("Truncated run file")
            decoder = zstd.ZstdDecompressor()
            raw = decoder.decompress(frame, raw_length + 1)
            if not decoder.eof or decoder.unused_data or len(raw) != raw_length:
                raise ValueError("Invalid run block")
            position = 0
            while position < len(raw):
                bits = raw[position]
                position += 1
                if bits not in (2, 3):
                    raise ValueError("Invalid run record")
                key_length, position = _decode_varint(raw, position)
                if position + key_length > len(raw):
                    raise ValueError("Truncated run record")
                key = raw[position:position + key_length]
                position += key_length
                data_length, position = _decode_varint(raw, position)
                if position + data_length > len(raw):
                    raise ValueError("Truncated run record")
                data = raw[position:position + data_length]
                position += data_length
                yield bits, key, data


def _merged_records(paths: Sequence[Path], rows: int) -> Iterator[tuple[int, bytes, bytes]]:
    with ExitStack() as stack:
        readers = [stack.enter_context(_RunReader(path)) for path in paths]
        heap: list[tuple[int, bytes, int, bytes, _RunReader]] = []

        def advance(index: int, reader: _RunReader) -> None:
            record = reader.next()
            if record is None:
                return
            bits, key, data = record
            heapq.heappush(heap, (bits, key, index, data, reader))

        for index, reader in enumerate(readers):
            advance(index, reader)
        while heap:
            bits, key, index, data, reader = heapq.heappop(heap)
            datas = [data]
            advance(index, reader)
            while heap and heap[0][0] == bits and heap[0][1] == key:
                _, _, next_index, next_data, next_reader = heapq.heappop(heap)
                datas.append(next_data)
                advance(next_index, next_reader)
            if len(datas) == 1:
                yield bits, key, datas[0]
            else:
                streams = [postings(item, bits, rows) for item in datas]
                merged = bytearray()
                previous = 0
                for line, mask in heapq.merge(*streams):
                    if line <= previous:
                        raise ValueError("Duplicate or unordered posting")
                    _write_varint(merged, ((line - previous - 1) << bits) | mask)
                    previous = line
                yield bits, key, bytes(merged)


def _merge_to_run(paths: Sequence[Path], destination: Path, scratch: _Scratch,
                  rows: int) -> None:
    writer = _RunWriter(destination, scratch)
    try:
        for bits, key, data in _merged_records(paths, rows):
            writer.add(bits, key, data)
    finally:
        writer.close()


class _Compressor:
    def __init__(self, dictionary: zstd.ZstdDict | None = None) -> None:
        self.engine = zstd.ZstdCompressor(options=OPTIONS, zstd_dict=dictionary)

    def compress(self, data: bytes) -> bytes:
        return self.engine.compress(data) + self.engine.flush(zstd.ZstdCompressor.FLUSH_FRAME)


class _ChunkWriter:
    def __init__(self, db: sqlite3.Connection, bits: int, rows: int, keys_per_chunk: int,
                 chunk_bytes: int = CHUNK_BYTES) -> None:
        self.db = db
        self.bits = bits
        self.rows = rows
        self.max_keys = keys_per_chunk
        self.chunk_bytes = chunk_bytes
        self.compressor = _Compressor()
        self.raw = bytearray()
        self.keys_in_frame = 0
        self.last_key: bytes | None = None
        self.previous_high: bytes | None = None
        self.previous_part = -1
        self.total = 0

    def add_key(self, key: bytes, data: bytes) -> None:
        if not key or b"\0" in key:
            raise ValueError("Unsupported empty or NUL key")
        if b"\0" in data:
            raise ValueError("Posting data contains NUL")
        if len(key) + len(data) + 1 <= self.chunk_bytes:
            self._add_entry(key, data)
            return
        limit = self.chunk_bytes - len(key) - 2
        if limit < 1:
            raise ValueError("Posting key exceeds chunk limit")
        for part in _encoded_parts(postings(data, self.bits, self.rows),
                                   self.bits, self.rows, limit):
            self._add_entry(key, part)

    def _add_entry(self, key: bytes, data: bytes) -> None:
        entry = key + b"\0" + data
        if len(entry) > self.chunk_bytes:
            raise ValueError("Chunk entry exceeds limit")
        if self.raw and (len(self.raw) + 1 + len(entry) > self.chunk_bytes
                         or (key != self.last_key and self.keys_in_frame >= self.max_keys)):
            self._flush()
        if key != self.last_key:
            self.keys_in_frame += 1
            self.last_key = key
        if self.raw:
            self.raw.extend(b"\0")
        self.raw.extend(entry)

    def _flush(self) -> None:
        if not self.raw:
            return
        if self.last_key is None:
            raise ValueError("Missing chunk high key")
        high = self.last_key
        part = self.previous_part + 1 if high == self.previous_high else 0
        frame = self.compressor.compress(bytes(self.raw))
        self.db.execute("INSERT INTO chunks VALUES(?,?,?,?)", (self.bits, high, part, frame))
        self.total += len(frame)
        self.previous_high = high
        self.previous_part = part
        self.raw.clear()
        self.keys_in_frame = 0
        self.last_key = None

    def finish(self) -> int:
        self._flush()
        return self.total


def _train_dictionary(rows: list[bytes]) -> zstd.ZstdDict:
    if not rows:
        raise ValueError("No records to train a display dictionary")
    samples = list(rows[::3]) or list(rows)
    while len(samples) < 8:
        samples.extend(samples[:8 - len(samples)])
    return zstd.train_dict(samples, DICT_SIZE)


def build_rows(rows_iter: Iterable[Core], db: sqlite3.Connection, prefix: core.Prefix,
               rows_per_block: int = ROWS, keys_per_chunk: int = CHUNK,
               scratch_limit: int = 8 << 30, chunk_bytes: int | None = None,
               measure_plain: bool = False,
               progress: Callable[[int], None] | None = None) -> dict[str, int]:
    if not 1 <= rows_per_block <= 128:
        raise ValueError("Invalid display block size")
    if keys_per_chunk < 1:
        raise ValueError("Invalid chunk key count")
    if chunk_bytes is None:
        chunk_bytes = CHUNK_BYTES
    db.execute("PRAGMA page_size=1024")
    db.executescript(SCHEMA)
    database = db.execute("PRAGMA database_list").fetchone()
    if database is None or not isinstance(database[2], str) or not database[2]:
        raise ValueError("Compact build requires a file database")
    path = Path(database[2])
    with tempfile.TemporaryDirectory(dir=path.parent, prefix=".compact-runs-") as folder:
        scratch = _Scratch(Path(folder), scratch_limit)
        runs: list[Path] = []
        pending_text: dict[bytes, dict[int, int]] = {}
        pending_exact: dict[bytes, dict[int, int]] = {}
        pending_count = 0
        buffered: list[bytes] = []
        buffered_bytes = 0
        block_rows: list[bytes] = []
        dictionary: zstd.ZstdDict | None = None
        display_compressor: _Compressor | None = None
        block_number = 0
        display_shared = 0
        display_plain = 0
        text_bytes = exact_bytes = 0
        text_batch: list[tuple[int, str, str]] = []
        text_batch_bytes = 0
        fts = sqlite3.connect(":memory:")
        fts.execute(FTS_SCHEMA)

        def add_posting(bits: int, key: bytes, line: int, mask: int) -> None:
            nonlocal pending_count
            if not key or b"\0" in key:
                raise ValueError("Unsupported empty or NUL key")
            pending = pending_text if bits == 2 else pending_exact
            items = pending.get(key)
            if items is None:
                pending[key] = {line: mask}
                pending_count += 1
                return
            old = items.get(line)
            if old is None:
                items[line] = mask
                pending_count += 1
            else:
                items[line] = old | mask

        def flush_run() -> None:
            nonlocal pending_count
            if not pending_text and not pending_exact:
                return
            run_path = scratch.path("run")
            writer = _RunWriter(run_path, scratch)
            try:
                for key in sorted(pending_text):
                    writer.add(2, key, encode(pending_text[key], 2, prefix.rows))
                for key in sorted(pending_exact):
                    writer.add(3, key, encode(pending_exact[key], 3, prefix.rows))
            finally:
                writer.close()
            runs.append(run_path)
            pending_text.clear()
            pending_exact.clear()
            pending_count = 0

        def flush_text_batch() -> None:
            nonlocal text_batch_bytes
            if not text_batch:
                return
            fts.executemany("INSERT INTO batch(rowid,title,author) VALUES(?,?,?)", text_batch)
            fts.execute("CREATE VIRTUAL TABLE words USING fts5vocab(batch,instance)")
            for term, line, column in fts.execute("SELECT term,doc,col FROM words"):
                if not isinstance(term, str) or not isinstance(line, int):
                    raise ValueError("Invalid text posting")
                mask = COLUMNS.get(column)
                if mask is None or mask == 3:
                    raise ValueError("Invalid text posting column")
                add_posting(2, term.encode("utf-8"), line, mask)
            fts.execute("DROP TABLE words")
            fts.execute("DROP TABLE batch")
            fts.execute(FTS_SCHEMA)
            fts.commit()
            text_batch.clear()
            text_batch_bytes = 0
            if pending_count >= MAX_PENDING:
                flush_run()

        def flush_display_block() -> None:
            nonlocal block_number, display_shared, display_plain
            if not block_rows or dictionary is None:
                return
            raw = b"\n".join(block_rows)
            if len(raw) > core.BLOCK_LIMIT:
                raise ValueError("Metadata display block exceeds decode limit")
            if display_compressor is None:
                raise ValueError("Missing display compressor")
            frame = display_compressor.compress(raw)
            db.execute("INSERT INTO display VALUES(?,?)", (block_number, frame))
            display_shared += len(frame)
            if measure_plain:
                display_plain += len(zstd.compress(raw, options=OPTIONS))
            block_number += 1
            block_rows.clear()

        def finish_dictionary() -> None:
            nonlocal dictionary, display_compressor, display_shared, buffered_bytes
            if dictionary is not None:
                return
            if not buffered:
                raise ValueError("No records found")
            dictionary = _train_dictionary(buffered)
            display_compressor = _Compressor(dictionary)
            db.execute("INSERT INTO header VALUES(?,?,?,?,?)",
                       (prefix.key, prefix.sha256, prefix.rows, rows_per_block,
                        dictionary.dict_content))
            display_shared += len(dictionary.dict_content)
            pending_rows = list(buffered)
            buffered.clear()
            buffered_bytes = 0
            for row in pending_rows:
                block_rows.append(row)
                if len(block_rows) == rows_per_block:
                    flush_display_block()

        def display_row(row: bytes) -> None:
            nonlocal buffered_bytes, dictionary
            if dictionary is None:
                buffered.append(row)
                buffered_bytes += len(row)
                if len(buffered) >= TRAIN_ROWS or buffered_bytes >= TRAIN_BYTES:
                    finish_dictionary()
                return
            block_rows.append(row)
            if len(block_rows) == rows_per_block:
                flush_display_block()

        try:
            line = 0
            for row in rows_iter:
                line += 1
                if line > prefix.rows:
                    raise ValueError("Too many metadata rows")
                if row.origin != prefix.origin(line):
                    raise ValueError("Unexpected source coordinate")
                factored = factor_core(row)
                display_row(factored)
                for scheme, value in sorted(set(row.keys())):
                    if not value:
                        continue
                    if scheme == "id":
                        key, mask = value, 1
                    elif scheme == "claim:aarecord_id":
                        key, mask = value, 2
                    else:
                        name = scheme.removeprefix("claim:")
                        if ":" in name:
                            raise ValueError("Ambiguous scheme")
                        key, mask = name + ":" + value, 4
                    add_posting(3, key.encode("utf-8"), line, mask)
                title = row.preferred("title")
                author = row.preferred("author")
                text_batch.append((line, title, author))
                text_batch_bytes += len(title) + len(author)
                if (len(text_batch) >= TEXT_BATCH_ROWS
                        or text_batch_bytes >= TEXT_BATCH_BYTES):
                    flush_text_batch()
                if pending_count >= MAX_PENDING:
                    flush_run()
                if progress is not None and line % PROGRESS_ROWS == 0:
                    progress(line)
            if line != prefix.rows:
                raise ValueError(f"Expected {prefix.rows} metadata rows, got {line}")
            flush_text_batch()
            flush_run()
            finish_dictionary()
            if block_rows:
                flush_display_block()
        finally:
            fts.close()
        if progress is not None:
            progress(prefix.rows)
        db.commit()
        while len(runs) > MERGE_FANIN:
            merged_runs: list[Path] = []
            for index in range(0, len(runs), MERGE_FANIN):
                group = runs[index:index + MERGE_FANIN]
                if len(group) == 1:
                    merged_runs.append(group[0])
                    continue
                destination = scratch.path("merge")
                _merge_to_run(group, destination, scratch, prefix.rows)
                for old in group:
                    scratch.remove(old)
                merged_runs.append(destination)
            runs = merged_runs
        writers = {2: _ChunkWriter(db, 2, prefix.rows, keys_per_chunk, chunk_bytes),
                   3: _ChunkWriter(db, 3, prefix.rows, keys_per_chunk, chunk_bytes)}
        if runs:
            for bits, key, data in _merged_records(runs, prefix.rows):
                writers[bits].add_key(key, data)
        for bits, writer in writers.items():
            total = writer.finish()
            if bits == 2:
                text_bytes = total
            else:
                exact_bytes = total
        for path in runs:
            scratch.remove(path)
        db.commit()
        verify_segment(db, prefix)
    result = dict(display_shared=display_shared, text=text_bytes, exact=exact_bytes)
    if measure_plain:
        result["display_plain"] = display_plain
    return result


def build(source: sqlite3.Connection, db: sqlite3.Connection, prefix: core.Prefix,
          rows_per_block: int = ROWS, keys_per_chunk: int = CHUNK,
          chunk_bytes: int | None = None) -> dict[str, int]:
    core.receipt(source, prefix)
    return build_rows(_reference_rows(source, prefix), db, prefix, rows_per_block,
                      keys_per_chunk, chunk_bytes=chunk_bytes, measure_plain=True)


def verify_segment(db: sqlite3.Connection, prefix: core.Prefix) -> dict[str, int]:
    rows_per_block, dictionary = header(db, prefix)
    if db.execute("PRAGMA integrity_check").fetchone() != ("ok",):
        raise ValueError("SQLite integrity failure")
    blocks = (prefix.rows + rows_per_block - 1) // rows_per_block
    line = 0
    for number in range(blocks):
        expected = min(rows_per_block, prefix.rows - number * rows_per_block)
        rows = display(db, dictionary, number, expected)
        for raw in rows:
            line += 1
            expand(prefix.origin(line), raw)
    if line != prefix.rows:
        raise ValueError("Incorrect display row count")
    count = 0
    previous_bits: int | None = None
    previous_key: bytes | None = None
    previous_frame_high: bytes | None = None
    next_part = 0
    for bits, high, part, frame in _all_chunk_rows(db):
        if bits not in (2, 3) or not isinstance(high, bytes) or not isinstance(part, int):
            raise ValueError("Invalid chunk directory")
        if part < 0:
            raise ValueError("Invalid chunk part")
        if previous_bits is not None and bits < previous_bits:
            raise ValueError("Invalid chunk kind order")
        if bits != previous_bits:
            previous_bits = bits
            previous_frame_high = None
            previous_key = None
        if high == previous_frame_high:
            if part != next_part:
                raise ValueError("Invalid chunk part order")
        elif part != 0:
            raise ValueError("Invalid chunk part order")
        next_part = part + 1
        previous_frame_high = high
        last_term: bytes | None = None
        frame_items = list(entries(frame))
        if not frame_items:
            raise ValueError("Empty chunk frame")
        for term, data in frame_items:
            if not term or b"\0" in term:
                raise ValueError("Invalid chunk key")
            if last_term is not None and term < last_term:
                raise ValueError("Invalid dictionary order")
            if previous_key is not None and term < previous_key:
                raise ValueError("Invalid dictionary order")
            last_term = term
            for _line, mask in postings(data, bits, prefix.rows):
                if not mask:
                    raise ValueError("Invalid posting")
            count += 1
        if last_term != high:
            raise ValueError("Incorrect dictionary boundary")
        if last_term is not None:
            previous_key = last_term
    return {"display": line, "keys": count}


def verify(source: sqlite3.Connection, db: sqlite3.Connection, prefix: core.Prefix) -> dict[str, int]:
    core.receipt(source, prefix)
    rows_per_block, dictionary = header(db, prefix)
    if db.execute("PRAGMA integrity_check").fetchone() != ("ok",):
        raise ValueError("SQLite integrity failure")
    reference = _reference_rows(source, prefix)
    line = 0
    for number in range((prefix.rows + rows_per_block - 1) // rows_per_block):
        expected = min(rows_per_block, prefix.rows - number * rows_per_block)
        rows = display(db, dictionary, number, expected)
        for raw in rows:
            line += 1
            origin = prefix.origin(line)
            if expand(origin, raw) != next(reference):
                raise ValueError(f"Display mismatch at {origin}")
    counts = {"display": line}
    source.execute("CREATE VIRTUAL TABLE IF NOT EXISTS temp.words USING fts5vocab(main,terms,instance)")
    version = db.execute("PRAGMA user_version").fetchone()
    if version == (3,):
        chunk_query = "SELECT bits,high,part,data FROM chunks WHERE bits=? ORDER BY high,part"
    elif version == (2,):
        chunk_query = "SELECT bits,high,data FROM chunks WHERE bits=? ORDER BY high"
    else:
        raise ValueError("Unsupported index version")
    for bits, name in ((2, "text"), (3, "exact")):
        expected_set: set[tuple[str, str, int]] = set(source.execute(
            "SELECT col,term,doc FROM words" if bits == 2 else "SELECT * FROM claims"))
        counts[name] = len(expected_set)
        previous = b""
        for row in db.execute(chunk_query, (bits,)):
            if version == (3,):
                _bits, high, _part, frame = row
            else:
                _bits, high, frame = row
            for key, data in entries(frame):
                if key < previous:
                    raise ValueError("Invalid dictionary order")
                previous = key
                value = key.decode()
                for item, mask in postings(data, bits, prefix.rows):
                    if bits == 2:
                        if mask & ~3:
                            raise ValueError("Invalid text posting")
                        if mask & 1:
                            expected_set.remove(("title", value, item))
                        if mask & 2:
                            expected_set.remove(("author", value, item))
                    else:
                        if mask & ~7:
                            raise ValueError("Invalid exact posting")
                        if mask & 1:
                            expected_set.remove(("id", value, item))
                        if mask & 2:
                            expected_set.remove(("claim:aarecord_id", value, item))
                        if mask & 4:
                            scheme, _, suffix = value.partition(":")
                            expected_set.remove(("claim:" + scheme, suffix, item))
            if high != previous:
                raise ValueError("Incorrect dictionary boundary")
        if expected_set:
            raise ValueError("Incomplete postings")
    return counts


def _stream_core(raw: object, origin: Coordinate) -> Core:
    if not isinstance(raw, dict):
        raise TypeError("catalog record must be a JSON object")
    envelope = cast(dict[str, object], raw)
    if envelope["_index"] != f"{origin.collection}__{origin.shard}":
        raise ValueError("Unexpected source shard")
    source_value = envelope["_source"]
    if not isinstance(source_value, dict):
        raise TypeError("catalog record must be a JSON object")
    source = cast(dict[str, object], source_value)
    rid = envelope["_id"]
    if not isinstance(rid, str):
        raise TypeError("_id must be text")
    if not rid or source["id"] != rid:
        raise ValueError("Inconsistent source ID")
    data_value = source["file_unified_data"]
    if not isinstance(data_value, dict):
        raise TypeError("catalog record must be a JSON object")
    data = cast(dict[str, object], data_value)
    search_value = source.get("search_only_fields", {})
    if not isinstance(search_value, dict):
        raise TypeError("catalog record must be a JSON object")
    search = cast(dict[str, object], search_value)
    ids_value = data["identifiers_unified"]
    if not isinstance(ids_value, dict):
        raise TypeError("catalog record must be a JSON object")
    ids = cast(dict[str, object], ids_value)
    return Core(
        origin,
        rid,
        {k: data[k] for k in CORE_DISPLAY_KEYS if k in data},
        {k: search[k] for k in CORE_LOOKUP_KEYS if k in search},
        {k: ids[k] for k in sorted(k for k in ids if k not in TECHNICAL)},
    )

def _stream_rows(stream: ReadableBytes, prefix: core.Prefix,
                 expected_sha256: str) -> Iterator[Core]:
    source = HashingReader(stream)
    with standard_gzip.GzipFile(fileobj=source, mode="rb") as parsed:
        for line in range(1, prefix.rows + 1):
            raw = parsed.readline(MAX_RECORD_BYTES + 1)
            if len(raw) > MAX_RECORD_BYTES:
                raise ValueError("Metadata record exceeds the size limit")
            if not raw:
                raise EOFError(f"Missing metadata line {line}")
            if not raw.endswith(b"\n"):
                raise ValueError(f"Missing or oversized metadata line {line}")
            yield _stream_core(json.loads(raw), prefix.origin(line))
        if parsed.read(1):
            raise ValueError("Metadata stream has extra records")
    while source.read(1 << 20):
        pass
    if source.hash.hexdigest() != expected_sha256:
        raise ValueError("Metadata SHA-256 does not match")


def import_stream(stream: ReadableBytes, prefix: core.Prefix, destination: Path, *,
                  max_db_bytes: int, min_free_bytes: int = 0,
                  rows_per_block: int = ROWS, keys_per_chunk: int = CHUNK,
                  scratch_limit: int = 8 << 30, chunk_bytes: int | None = None,
                  progress: Callable[[int], None] | None = None) -> int:
    if max_db_bytes <= 0 or min_free_bytes < 0 or scratch_limit < 1:
        raise ValueError("Invalid compact build budget")
    if destination.exists():
        with closing(sqlite3.connect(destination.as_uri() + "?mode=ro", uri=True)) as db:
            verify_segment(db, prefix)
        return 0

    def build(db: sqlite3.Connection) -> int:
        build_rows(_stream_rows(stream, prefix, prefix.sha256), db, prefix,
                   rows_per_block, keys_per_chunk, scratch_limit=scratch_limit,
                   chunk_bytes=chunk_bytes, progress=progress)
        return prefix.rows

    return publish_database(destination, max_db_bytes, min_free_bytes, build, page_size=1024)
