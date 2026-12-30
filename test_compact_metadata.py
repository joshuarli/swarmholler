from compression import zstd
from contextlib import closing
import errno
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

import metadata_compact as compact
import metadata_core as core


class CompactTest(unittest.TestCase):
    def test_gaps(self):
        items = {1: 3, 2: 1, 63: 2, 9999: 3}
        self.assertEqual(dict(compact.postings(compact.encode(items, 2), 2)), items)
        for invalid in (b"", b"\0", b"\x80", b"\x80\x80\x80\1", b"\x04", b"\xff\xff\x7f"):
            with self.assertRaises(ValueError):
                list(compact.postings(invalid, 2))
        frame = zstd.compress(b"abc")
        for bad in (frame[:-1], frame + frame):
            with self.assertRaises((ValueError, zstd.ZstdError)):
                compact.unpack(bad)
        with patch.object(core, "BLOCK_LIMIT", 2), self.assertRaises(ValueError):
            compact.unpack(frame)

    def test_alias_and_exception_round_trip(self):
        display = dict.fromkeys(compact.DISPLAY_KEYS, "")
        search = dict.fromkeys(sorted(compact.LOOKUP), "")
        ids = {"aarecord_id": ["oclc:42"], "oclc": ["42"], "isbn10": ["01", "01"]}
        for i, fields in enumerate((search, dict(search, search_title="other"),
                                    dict(search, search_author=None), {})):
            raw = json.dumps(["oclc:42", display, fields, ids], separators=(",", ":")).encode()
            packed = compact.factor(raw)
            self.assertEqual(raw == packed, i != 0)
            origin = core.Prefix("aarecords", 3, "0" * 64).origin(1)
            row = core.decode(origin, raw)
            self.assertEqual(compact.factor_core(row), packed)
            self.assertEqual(compact.expand(origin, packed), row)

    def test_search(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        family = "aarecords_metadata"
        self.enterContext(patch.object(core, "ROOT", root))
        self.enterContext(patch.object(core, "FAMILIES", (family,)))
        self.enterContext(patch.object(core, "PREFIX_ROWS", 260))
        self.enterContext(patch.object(core, "RESERVE", 0))
        self.enterContext(patch.object(compact, "DICT_SIZE", 1024))
        lines = []
        for i in range(core.PREFIX_ROWS):
            rid = f"oclc:{i}"
            fields = dict(title_best=f"Été 雪 token{i}", author_best="Smith" if i % 2 else "Jones",
                          identifiers_unified=dict(aarecord_id=[rid], oclc=[str(i)], custom=["shared"]))
            source = dict(id=rid, file_unified_data=fields)
            lines.append(json.dumps(dict(_index=family+"__0", _id=rid, _source=source)))
        path = root / "source.gz"
        payload = gzip.compress(("\n".join(lines) + "\n").encode())
        path.write_bytes(payload)
        self.enterContext(patch.dict(core.PREFIX_SHA256, {family: hashlib.sha256(payload).hexdigest()}))
        core.install(path, family)
        with (closing(sqlite3.connect(core.segment(family))) as source_db,
              closing(sqlite3.connect(root / (family + ".db"))) as db):
            compact.build(source_db, db, core.pinned(family), keys_per_chunk=8)
            self.assertEqual(compact.verify(source_db, db, core.pinned(family))["display"], 260)
            for q in ("été", "ete", "雪", "toKeN*", "oclc:7", "aarecord_id:oclc:7",
                      "custom:shared", "custom:Shared", "token257", "Smith", "nohit"):
                for offset, author in ((0, ""), (61, "Jones"), (126, "Smith")):
                    self.assertEqual(compact.search(root, q, "", author, offset, 25),
                                     core.search(q, "", author, offset, 25))
            self.assertEqual(compact.search(root, title="Smith"), [])
            db.execute("DELETE FROM chunks WHERE bits=2")
            with self.assertRaises(ValueError):
                compact.verify(source_db, db, core.pinned(family))


class StreamTest(unittest.TestCase):
    def fixture(self, family: str, shard: int, count: int,
                title: str) -> tuple[Path, bytes, core.Prefix]:
        lines = []
        for i in range(count):
            rid = f"oclc:{i}"
            data = dict(title_best=title + (" 雪" if i % 7 == 0 else ""),
                        author_best="Smith" if i % 2 else "Jones",
                        identifiers_unified=dict(aarecord_id=[rid], oclc=[str(i)],
                                                 custom=["same", "Same"]))
            source = dict(id=rid, file_unified_data=data)
            lines.append(json.dumps(dict(_index=f"{family}__{shard}", _id=rid, _source=source)))
        payload = gzip.compress(("\n".join(lines) + "\n").encode())
        path = Path(self.enterContext(tempfile.TemporaryDirectory())) / "input.json.gz"
        path.write_bytes(payload)
        prefix = core.Prefix(family, shard, hashlib.sha256(payload).hexdigest(), count)
        return path, payload, prefix

    def test_stream_round_trip_and_reference_parity(self):
        family, shard = "aarecords_metadata", 1
        count = 10_050
        path, payload, prefix = self.fixture(family, shard, count, "the shared token")
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        destination = root / "segment.db"
        reference = root / "reference.db"
        with (patch.object(core, "RESERVE", 1), patch.object(core, "SEGMENT_LIMIT", 16 << 20)):
            self.assertEqual(core.install_prefix(path, prefix, reference), count)
        self.assertEqual(compact.import_stream(io.BytesIO(payload), prefix, destination,
                                               max_db_bytes=16 << 20, scratch_limit=16 << 20), count)
        with closing(sqlite3.connect(destination)) as db:
            self.assertEqual(db.execute("SELECT rows FROM header").fetchone(), (count,))
            self.assertEqual(db.execute("PRAGMA user_version").fetchone(), (3,))
            self.assertEqual(db.execute("PRAGMA page_size").fetchone(), (1024,))
        queries = (
            ("oclc:41", "", "", 0, 20), ("custom:same", "", "", 0, 20),
            ("the shared", "", "", 0, 20), ("雪", "", "", 0, 20),
            ("", "shared", "", 30, 20), ("", "", "Smith", 9990, 20),
            ("missing", "", "", 0, 20),
        )
        for query in queries:
            expected = core.search_segments([(reference, prefix)], *query)
            actual = compact.search_segments([(destination, prefix)], *query)
            self.assertEqual(actual, expected, query)
        self.assertEqual(len(compact.search_segments([(destination, prefix)], "", "shared", "", 0, 100)),
                         100)
        self.assertEqual(len(compact.search_segments([(destination, prefix)], "the", "", "", 0, 200)), 200)
        self.assertEqual(compact.import_stream(io.BytesIO(), prefix, destination,
                                               max_db_bytes=16 << 20), 0)

    def test_stream_refusals_clean_up(self):
        family, shard = "aarecords", 2
        count = 40
        path, payload, prefix = self.fixture(family, shard, count, "stream")
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        destination = root / "segment.db"
        bad = core.Prefix(family, shard, "0" * 64, count)
        with self.assertRaisesRegex(ValueError, "SHA-256"):
            compact.import_stream(io.BytesIO(payload), bad, destination, max_db_bytes=1 << 20)
        self.assertEqual(list(root.iterdir()), [])
        truncated = payload[:-2]
        short = core.Prefix(family, shard, hashlib.sha256(truncated).hexdigest(), count)
        with self.assertRaises((EOFError, OSError, zstd.ZstdError)):
            compact.import_stream(io.BytesIO(truncated), short, destination, max_db_bytes=1 << 20)
        self.assertEqual(list(root.iterdir()), [])
        with self.assertRaisesRegex(OSError, "scratch"):
            compact.import_stream(io.BytesIO(payload), prefix, destination,
                                  max_db_bytes=1 << 20, scratch_limit=8)
        self.assertEqual(list(root.iterdir()), [])
        with patch.object(os, "link", side_effect=OSError(errno.ENOSPC, "full")):
            with self.assertRaises(OSError):
                compact.import_stream(io.BytesIO(payload), prefix, destination, max_db_bytes=1 << 20)
        self.assertEqual(list(root.iterdir()), [])
        self.assertEqual(compact.import_stream(io.BytesIO(payload), prefix, destination,
                                               max_db_bytes=1 << 20), count)
        self.assertEqual(list(root.iterdir()), [destination])

    def test_stream_deterministic_rebuild(self):
        family, shard = "aarecords", 5
        count = 300
        _path, payload, prefix = self.fixture(family, shard, count, "deterministic")
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        first, second = root / "first.db", root / "second.db"
        for destination in (first, second):
            self.assertEqual(compact.import_stream(io.BytesIO(payload), prefix, destination,
                                                   max_db_bytes=8 << 20), count)
        self.assertEqual(first.read_bytes(), second.read_bytes())

    def test_external_merge_passes_and_full_posting_verification(self):
        family, shard, count = "aarecords_metadata", 6, 300
        path, payload, prefix = self.fixture(family, shard, count, "merge")
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        destination = root / "segment.db"
        reference = root / "reference.db"
        with (patch.object(core, "RESERVE", 1), patch.object(core, "SEGMENT_LIMIT", 16 << 20)):
            core.install_prefix(path, prefix, reference)
        with (
            patch.object(compact, "MAX_PENDING", 40),
            patch.object(compact, "MERGE_FANIN", 2),
        ):
            self.assertEqual(compact.import_stream(io.BytesIO(payload), prefix, destination,
                                                   max_db_bytes=8 << 20, chunk_bytes=180), count)
        with closing(sqlite3.connect(reference.as_uri() + "?mode=ro", uri=True)) as source_db, \
                closing(sqlite3.connect(destination.as_uri() + "?mode=ro", uri=True)) as db:
            verified = compact.verify(source_db, db, prefix)
            self.assertEqual(verified["display"], count)
        self.assertEqual(len(compact.search_segments([(destination, prefix)], "merge", "", "", 0, 500)),
                         count)

    def test_stream_admission_precedes_reads(self):
        family, shard = "aarecords", 3
        payload = gzip.compress(b"")
        prefix = core.Prefix(family, shard, hashlib.sha256(payload).hexdigest(), 1)
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        class ForbiddenRead:
            def read(self, size: int, /) -> bytes:
                raise AssertionError("admission must reject before reading")
        with self.assertRaisesRegex(OSError, "Insufficient free space"):
            compact.import_stream(ForbiddenRead(), prefix, root / "segment.db",
                                  max_db_bytes=1 << 20, min_free_bytes=10**15)
        with self.assertRaisesRegex(ValueError, "budget"):
            compact.import_stream(ForbiddenRead(), prefix, root / "segment.db", max_db_bytes=0)
        self.assertEqual(list(root.iterdir()), [])

    def test_chunk_splitting_and_duplicate_terms(self):
        family, shard = "aarecords_journals", 4
        count = 420
        path, payload, prefix = self.fixture(family, shard, count, "the")
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        destination = root / "segment.db"
        reference = root / "reference.db"
        with (patch.object(core, "RESERVE", 1), patch.object(core, "SEGMENT_LIMIT", 16 << 20)):
            core.install_prefix(path, prefix, reference)
        self.assertEqual(compact.import_stream(io.BytesIO(payload), prefix, destination,
                                               max_db_bytes=8 << 20, chunk_bytes=180), count)
        with closing(sqlite3.connect(destination)) as db:
            split = db.execute("SELECT count(*) FROM chunks WHERE bits=2 AND high=? AND part>0",
                               (b"the",)).fetchone()
            assert split is not None
            self.assertGreater(split[0], 0)
        for query in (("", "the", "", 0, 420), ("", "the", "", 0, 20), ("the", "", "", 0, 20),
                      ("oclc:419", "", "", 0, 20)):
            expected = core.search_segments([(reference, prefix)], *query)
            actual = compact.search_segments([(destination, prefix)], *query)
            self.assertEqual(actual, expected, query)
