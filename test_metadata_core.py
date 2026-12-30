import errno
import gzip
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

import federation
import metadata_core as catalog


class Slice(unittest.TestCase):
    def setUp(self):
        folder = self.enterContext(tempfile.TemporaryDirectory())
        self.root = Path(folder)
        self.enterContext(patch.object(catalog, "ROOT", self.root))
        self.enterContext(patch.object(catalog, "PREFIX_ROWS", 35))
        self.enterContext(patch.object(catalog, "RESERVE", 1))
        self.enterContext(patch.dict(catalog.PREFIX_SHA256))
        self.enterContext(patch.dict(federation.DATABASES, {"native": self.root / "native.db"}, clear=True))
        self.files: dict[str, Path] = {}
        for family in catalog.FAMILIES:
            lines = []
            for n in range(35):
                data = dict(title_best="雪 Écologie", author_best="Smith" if n % 2 else "Jones",
                            year_best="ca. 1980", edition_varia_best=str(n),
                            identifiers_unified=dict(isbn10=["001", "002", "001"],
                                                     custom=["AbC"], doi=["10.1234/Alt"]))
                src = dict(id="oclc:42", file_unified_data=data)
                lines.append(json.dumps(dict(_index=family+"__0", _id=src["id"], _source=src)))
            path = self.root / (family + ".gz")
            payload = gzip.compress(("\n".join(lines) + "\n").encode())
            path.write_bytes(payload)
            catalog.PREFIX_SHA256[family] = hashlib.sha256(payload).hexdigest()
            self.files[family] = path

    def test_round_trip_and_pagination(self):
        for family in reversed(catalog.FAMILIES):
            self.assertEqual(catalog.install(self.files[family], family), 35)
        expected = [(family, n) for family in catalog.FAMILIES for n in range(1, 36)]
        for query in ("oclc:42", "custom:AbC", "isbn10:002", "10.1234/ALT", "雪 ecol*"):
            rows = catalog.search(query, limit=105)
            self.assertEqual([(row["collection"], row["source_line"]) for row in rows], expected)
            self.assertEqual(catalog.search(query, offset=31, limit=9), rows[31:40])
            self.assertEqual(rows[0]["year"], "ca. 1980")
            self.assertEqual(rows[0]["edition"], "0")
            self.assertEqual(rows[1]["edition"], "1")
        self.assertEqual(catalog.search("custom:abc"), [])
        self.assertEqual(catalog.search("isbn10:002", author="Smith")[0]["source_line"], 2)
        self.assertEqual(catalog.search(title="Smith"), [])
        self.assertEqual(len(federation.local(None, "all", "雪", limit=105)), 105)
        self.assertEqual(len(federation.local(None, "metadata", "isbn10:001", limit=105)), 105)
        with patch("scimag.lookup", return_value=[]):
            self.assertEqual(len(federation.local(None, "all", "doi:10.1234/Alt", limit=105)), 105)
        budget = catalog.budget()
        remaining = budget["projected_remaining"]
        assert isinstance(remaining, int)
        required = remaining + catalog.SEGMENT_LIMIT + catalog.RESERVE
        with patch("shutil.disk_usage") as disk:
            disk.return_value.free = required - 1
            self.assertFalse(catalog.budget()["crawl_fits"])
            disk.return_value.free = required
            self.assertTrue(catalog.budget()["crawl_fits"])

    def test_resume_and_corruption(self):
        a, b, _ = catalog.FAMILIES
        catalog.install(self.files[a], a)
        self.assertFalse(catalog.budget()["crawl_fits"])
        before = catalog.segment(a).stat()
        with patch("os.link", side_effect=OSError(errno.ENOSPC, "disk full")):
            with self.assertRaises(OSError):
                catalog.install(self.files[b], b)
        self.assertEqual(catalog.installed(), [a])
        self.assertEqual(catalog.install(self.files[a], a), 0)
        self.assertEqual(catalog.segment(a).stat().st_ino, before.st_ino)
        self.assertEqual(catalog.install(self.files[b], b), 35)
        db = sqlite3.connect(catalog.segment(a))
        try:
            db.execute("UPDATE blocks SET payload=x'00' WHERE number=0")
            db.commit()
        finally:
            db.close()
        with self.assertRaises(ValueError):
            catalog.search("雪")
        with self.assertRaises(ValueError):
            catalog.install(self.files[a], a)

    def test_admission_and_replay(self):
        family = catalog.FAMILIES[0]
        path = self.files[family]
        with patch("shutil.disk_usage") as disk:
            disk.return_value.free = catalog.SEGMENT_LIMIT
            with self.assertRaises(OSError):
                catalog.install(path, family)
        with patch.object(catalog, "SEGMENT_LIMIT", 4096):
            with self.assertRaises(OSError):
                catalog.install(path, family)
        with patch.dict(catalog.PREFIX_SHA256, {family: "0" * 64}):
            with self.assertRaises(ValueError):
                catalog.install(path, family)
        with patch("os.link", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                catalog.install(path, family)
        self.assertEqual(set(self.root.iterdir()), set(self.files.values()))
        self.assertEqual(catalog.install(path, family), 35)

    def test_prefix_validation(self):
        for family, shard, sha256, rows in (
            ("unknown", 0, "0" * 64, 1), ("aarecords", 12, "0" * 64, 1),
            ("aarecords", True, "0" * 64, 1), ("aarecords", 0, "0" * 63, 1),
            ("aarecords", 0, "0" * 64, 0), ("aarecords", 0, "0" * 64, True),
        ):
            with self.assertRaises(ValueError):
                catalog.Prefix(family, shard, sha256, rows)

    def test_search_segments_keep_shard_provenance(self):
        family = catalog.FAMILIES[0]
        catalog.install(self.files[family], family)
        lines = []
        for n in range(catalog.PREFIX_ROWS):
            data = dict(title_best="Other", author_best="Jones", identifiers_unified=dict(oclc=["42"]))
            src = dict(id="oclc:42", file_unified_data=data)
            lines.append(json.dumps(dict(_index=family + "__1", _id=src["id"], _source=src)))
        payload = gzip.compress(("\n".join(lines) + "\n").encode())
        path = self.root / "shard1.gz"
        path.write_bytes(payload)
        prefix = catalog.Prefix(family, 1, hashlib.sha256(payload).hexdigest(), catalog.PREFIX_ROWS)
        destination = self.root / "shard1.db"
        self.assertEqual(catalog.install_prefix(path, prefix, destination), catalog.PREFIX_ROWS)
        segments = [(catalog.segment(family), catalog.pinned(family)), (destination, prefix)]
        rows = catalog.search_segments(segments, "oclc:42", "", "", 0, 70)
        expected = [(family, shard, line) for shard in (0, 1)
                    for line in range(1, catalog.PREFIX_ROWS + 1)]
        self.assertEqual([(r["collection"], r["source_shard"], r["source_line"]) for r in rows], expected)
        self.assertEqual(len({r["source_id"] for r in rows}), 70)
        self.assertEqual(catalog.search_segments(segments, "oclc:42", "", "", 30, 10), rows[30:40])

    def test_replay_refuses_missing_text_postings(self):
        family = catalog.FAMILIES[0]
        path = self.files[family]
        catalog.install(path, family)
        db = sqlite3.connect(catalog.segment(family))
        try:
            db.execute("INSERT INTO terms(terms) VALUES('delete-all')")
            db.commit()
        finally:
            db.close()
        with self.assertRaisesRegex(ValueError, "FTS mismatch"):
            catalog.install(path, family)
