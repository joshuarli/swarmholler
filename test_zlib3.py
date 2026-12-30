import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import zlib3


class ZlibTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        folder = Path(tmp.name) / "metadata?#%"
        folder.mkdir()
        path = folder / "sample.db"
        self.enterContext(patch.object(zlib3, "DB", path))
        with closing(sqlite3.connect(path)) as db:
            db.executescript(zlib3.CREATE)
            db.execute(
                "insert into books values (?,?,?,?,?,?,?,?,?,?,?)",
                (
                    123,
                    "aacid__zlib3_records__example",
                    "Cryptography Basics",
                    "Áda Author",
                    "2023",
                    "english",
                    "pdf",
                    "ab" * 16,
                    500,
                    '["01234"]',
                    "2023-03-15",
                ),
            )
            db.executescript(zlib3.INDEX)

    def test_lookup(self):
        row = zlib3.search(title="cryptograph*", author="Ada")[0]
        self.assertEqual(row["md5"], "")
        self.assertEqual(row["md5_reported"], "ab" * 16)
        self.assertEqual(row["source_id"], "zlib3:123")
        self.assertEqual(row["isbns"], ["01234"])
        source_id, aacid = row["source_id"], row["aacid"]
        assert isinstance(source_id, str) and isinstance(aacid, str)
        for query in ("AB" * 16, source_id, aacid):
            self.assertEqual(zlib3.search(query), [row])

    def test_limits(self):
        self.assertFalse(zlib3.search("---"))
        self.assertFalse(zlib3.search("cryptography", offset=1))
        self.assertFalse(zlib3.search("zlib3:123", title="Author"))

    def test_file_mapping(self):
        import gzip
        import json

        source = zlib3.DB.with_suffix(".gz")
        inventory = zlib3.DB.with_suffix(".json")
        name = "annas_archive_data__aacid__zlib3_files__20230808T051503Z--20230808T051504Z.torrent"
        stamp = "20230808T051503Z"
        key = "aacid__zlib3_files__" + stamp + "__123__AbC"
        header = b'"aacid","primary_id","md5","byte_offset","byte_length"\n'
        row = ('"' + key + '","123","' + "ab" * 16 + '",12345,456\n').encode()
        inventory.write_text(json.dumps([{"display_name": name, "btih": "a" * 40}]))
        with gzip.open(source, "wb") as f:
            f.write(header + row)
        original_catalog = zlib3.DB.read_bytes()
        zlib3.map_files(source, inventory)
        self.assertEqual(zlib3.DB.read_bytes(), original_catalog)
        linked = zlib3.search("zlib3:123")[0]
        self.assertEqual(linked["md5"], "ab" * 16)
        self.assertEqual(linked["file_aacid"], key)
        self.assertEqual(linked["btih"], "a" * 40)
        self.assertFalse(
            list(
                zlib3.file_rows(
                    iter([header, row.replace(b'"123"', b'"124"')]),
                    {stamp: True},
                    1,
                    500,
                )
            )
        )
        inventory.write_text(
            json.dumps([{"display_name": name, "btih": c * 40} for c in "ab"])
        )
        self.assertEqual(zlib3.release_table(inventory), {})
