from compression import zstd
from contextlib import closing
import gzip
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from benchmarks import compact_metadata as compact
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
            raw = json.dumps(["oclc:42", display, fields, ids]).encode()
            packed = compact.factor(raw)
            self.assertEqual(raw == packed, i != 0)
            origin = core.Prefix("aarecords", 3, "0" * 64).origin(1)
            self.assertEqual(compact.expand(origin, packed), core.decode(origin, raw))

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
