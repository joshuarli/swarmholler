import hashlib
import io
import json
import tarfile
import tempfile
import unittest
from importlib import import_module
from pathlib import Path
from unittest.mock import patch

import archive_map
import import_bundle as bundle
from test_archive_map import BencodeValue, bencode

try:
    libtorrent = import_module("libtorrent")
except ImportError:
    libtorrent = None


@unittest.skipUnless(libtorrent, "optional libtorrent bindings")
class ImportBundle(unittest.TestCase):
    def test_intersection(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            tar = root / "torrents.tar.xz"
            cache = root / "cache"
            inventory = root / "inventory.json"
            self.enterContext(patch.object(bundle, "CACHE", cache))
            self.enterContext(patch.object(bundle, "INVENTORY", inventory))
            self.enterContext(patch.object(archive_map, "DB", root / "db"))
            self.enterContext(patch.object(bundle, "RESERVE", 0))
            digest = "0123456789abcdef" * 2
            info: dict[bytes, BencodeValue] = {
                b"name": digest.encode() + b".pdf",
                b"length": 3,
                b"piece length": 16384,
                b"pieces": hashlib.sha1(b"abc").digest(),
            }
            h = hashlib.sha1(bencode(info)).hexdigest()
            inventory.write_text(
                json.dumps(
                    [dict(btih=h, display_name="a.torrent", group_name="books", url="")]
                )
            )
            data = bencode({b"info": info})
            other = bencode({b"info": {**info, b"name": b"other"}})
            with tarfile.open(tar, "w:xz") as t:
                for name, payload in [
                    ("../escape.torrent", data),
                    ("another.torrent", data),
                    ("unlisted.torrent", other),
                    ("run.sh", b"ignore"),
                ]:
                    entry = tarfile.TarInfo(name)
                    entry.size = len(payload)
                    t.addfile(entry, io.BytesIO(payload))
            with self.assertRaises(ValueError):
                bundle.run(tar)
            with patch.object(
                bundle, "SHA256", hashlib.sha256(tar.read_bytes()).hexdigest()
            ):
                result = bundle.run(tar)
                self.assertEqual(
                    result, dict(checked=3, added=1, paths=1, outside=1, errors=0)
                )
                self.assertEqual(bundle.run(tar)["added"], 0)
                self.assertEqual(archive_map.lookup(digest)[0]["btih"], h)
                self.assertEqual(list(cache.iterdir()), [cache / (h + ".torrent")])
                self.assertFalse((root / "escape.torrent").exists())
