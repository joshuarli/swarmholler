import hashlib
import json
import shutil
import tempfile
import unittest
from pathlib import Path
from typing import TypeAlias
from unittest.mock import patch

import archive_map


BencodeValue: TypeAlias = int | bytes | list["BencodeValue"] | dict[bytes, "BencodeValue"]


def bencode(obj: BencodeValue) -> bytes:
    if isinstance(obj, bytes):
        return str(len(obj)).encode() + b":" + obj
    if isinstance(obj, int):
        return b"i" + str(obj).encode() + b"e"
    if isinstance(obj, list):
        return b"l" + b"".join(map(bencode, obj)) + b"e"
    return (
        b"d" + b"".join(bencode(k) + bencode(v) for k, v in sorted(obj.items())) + b"e"
    )


@unittest.skipUnless(shutil.which("aria2c"), "needs aria2c")
class ReverseIndex(unittest.TestCase):
    def setUp(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.object(archive_map, "DB", folder / "index.db"))
        self.digest = "abc0" * 8
        h = self.digest.encode()
        names = [b"notes", b"prefix_" + h.upper() + b".PDF", h, h + b"." + h]
        info: dict[bytes, BencodeValue] = {
            b"name": b"items",
            b"piece length": 16384,
            b"pieces": hashlib.sha1(b"1234").digest(),
            b"files": [{b"length": 1, b"path": [name]} for name in names],
        }
        self.path = folder / "m_0.torrent"
        self.path.write_bytes(bencode({b"info": info}))
        self.inventory = folder / "inventory.json"
        self.record = {
            "display_name": self.path.name,
            "group_name": "test",
            "btih": hashlib.sha1(bencode(info)).hexdigest(),
            "url": "https://example.org/test",
        }
        self.inventory.write_text(json.dumps([self.record]))

    def test_entries(self):
        self.assertEqual(archive_map.build(self.inventory, [self.path, self.path]), 0)
        rows = archive_map.lookup(self.digest.upper())
        self.assertEqual([r["index"] for r in rows], [2, 3])
        self.assertEqual(rows[0]["extension"], "pdf")
        self.assertEqual(archive_map.select(self.path, rows[0]), (2, 1))
        with self.assertRaises(ValueError):
            archive_map.select(self.path, dict(rows[0], size=42))

    def test_wrong_info_hash(self):
        self.inventory.write_text(json.dumps([dict(self.record, btih="0" * 40)]))
        self.assertEqual(archive_map.build(self.inventory, [self.path]), 1)
        self.assertEqual(archive_map.lookup(self.digest), [])
        self.inventory.write_text(json.dumps([self.record]))
        self.assertEqual(archive_map.build(self.inventory, [self.path]), 0)
        self.assertEqual(len(archive_map.lookup(self.digest)), 2)
