import io
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
import zlib

from benchmarks.display_blocks import BLOCK, read_block, write_block
import native_aa
from inventory import metadata_coverage
from metadata import Coordinate, FAMILIES, LIST_IDS, core, projected_claims


class MetadataTest(unittest.TestCase):
    def test_missing_required_collection(self):
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder) / "report.json"
            segment = Path(folder) / "native_aa.db"
            db = sqlite3.connect(segment)
            try:
                db.executescript(native_aa.SCHEMA)
                native_aa.ingest_records(db, Path("aarecords__0.json.gz"), "a" * 64,
                    [{"_id": "md5:" + "b" * 32, "file_unified_data": {"title_best": "雪"}}],
                    lambda: None)
            finally:
                db.close()
            command = [sys.executable, "qualify_catalog.py", "--root", folder, "--output"]
            subprocess.run([*command, str(output)], check=True, capture_output=True, timeout=10)
            self.assertTrue(json.loads(output.read_bytes())["all_ok"])
            result = subprocess.run([*command, str(output), "--require", "aarecords"],
                                    check=False, capture_output=True, timeout=10)
            self.assertEqual(result.returncode, 1, result.stderr)
            report = json.loads(output.read_bytes())
            self.assertFalse(report["all_ok"])
            self.assertEqual(report["required"], ["aarecords"])
            self.assertTrue(report["segments"][0]["exact_sample"])
            before = segment.read_bytes()
            result = subprocess.run([*command, str(segment)], check=False, capture_output=True, timeout=10)
            self.assertEqual(result.returncode, 2)
            self.assertEqual(segment.read_bytes(), before)
            self.assertEqual(set(Path(folder).iterdir()), {output, segment})

    def test_pinned_coverage(self):
        with patch.object(Path, "read_bytes", return_value=b'{"partitions":[]}'):
            with self.assertRaises(ValueError):
                metadata_coverage([])
        source = json.loads(Path(__file__).with_name("metadata_source.json").read_bytes())
        rows = [(p["name"], p["sha256"], p["rows"]) for p in source["partitions"]]
        self.assertEqual(len(rows), 36)
        self.assertEqual(sum(p["parquet_parts"] for p in source["partitions"]), 334)
        full = metadata_coverage(reversed(rows))
        self.assertEqual(full["expected_rows"], dict(aarecords=63632048,
                         aarecords_journals=95689475, aarecords_metadata=1368490969))
        self.assertEqual(full["expected_rows"], full["matched_rows"])
        self.assertEqual(full["missing"], [])
        self.assertEqual(len(metadata_coverage([])["missing"]), 36)
        name, digest, count = rows[0]
        for invalid in ([rows[0], rows[0]], [(name, "0" * 64, count)], [(name, digest, count-1)]):
            partial = metadata_coverage([*invalid, ("unknown", digest, count)])
            self.assertEqual(partial["conflicts"], [name])
            self.assertEqual(partial["unknown"], ["unknown"])
            self.assertEqual(sum(partial["matched_rows"].values()), 0)

    def test_preserve_claims_and_display(self):
        for family in FAMILIES:
            data = dict(title_best="雪", author_best="", year_best="circa 1880",
                        publisher_best=None, edition_varia_best="II", edition_varia_additional=["III"],
                        identifiers_unified=dict(isbn10=["001", "002", "001"], doi=["10.1000/AbC"],
                                                 custom=["One", "one"], filepath=["private"]))
            source = dict(id="oclc:001", file_unified_data=data,
                          search_only_fields=dict(search_author="Áda", search_doi=["10.1000/B"]))
            raw = dict(_index=family + "__0", _id=source["id"], _source=source)
            row = core(raw, Coordinate(family, 0, 1))
            self.assertEqual(row.preferred("author"), "Áda")
            self.assertEqual(row.display["author_best"], "")
            self.assertIsNone(row.display["publisher_best"])
            self.assertNotIn("language_codes", row.display)
            self.assertEqual(row.display["year_best"], "circa 1880")
            self.assertEqual(row.display["edition_varia_additional"], ["III"])
            self.assertEqual(list(row.claims()), [("custom", "One"), ("custom", "one"),
                             ("doi", "10.1000/AbC"), ("isbn10", "001"), ("isbn10", "002"),
                             ("isbn10", "001"), ("doi", "10.1000/B")])
            self.assertIn(("claim:doi", "10.1000/abc"), row.keys())
            with self.assertRaises(ValueError):
                core(raw, Coordinate(family, 1, 1))
            with self.assertRaises(ValueError):
                core(dict(raw, _id="other"), row.origin)

    def test_projection(self):
        row: dict[str, object] = {k: [] for k in LIST_IDS}
        row.update(dois=["first", "second"], doi="first",
                   catalog_ids=[dict(scheme="custom", values=["a", "b"])])
        self.assertEqual(list(projected_claims(row)), [("doi", "first"), ("doi", "second"),
                                                       ("custom", "a"), ("custom", "b")])
        with self.assertRaises(TypeError):
            list(projected_claims(dict(row, dois=[123])))

    def test_bounded_blocks(self):
        offsets, data = io.BytesIO(), io.BytesIO()
        for i, payload in enumerate((b"abc" * 200, b"def" * 500)):
            write_block(offsets, data, payload, 4096)
            self.assertEqual(read_block(offsets, data, i, len(payload)), payload)
            with self.assertRaises(ValueError):
                read_block(offsets, data, i, len(payload) - 1)
        with self.assertRaises(ValueError):
            read_block(offsets, data, 2, 2048)
        with self.assertRaises(OSError):
            write_block(offsets, data, b"z", 1)
        for packed in (data.getvalue()[:-1], bytes(len(data.getvalue()))):
            with self.assertRaises((ValueError, zlib.error)):
                read_block(offsets, io.BytesIO(packed), 1, 2048)
        with self.assertRaises(ValueError):
            read_block(io.BytesIO(BLOCK.pack(2**64-1, 1)), data, 0, 2048)
