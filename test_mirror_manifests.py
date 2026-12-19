import hashlib
import heapq
import json
import shutil
import tempfile
import unittest
from pathlib import Path
from typing import TypedDict
from unittest.mock import patch

import archive_map
import mirror_manifests as mirror
from test_archive_map import BencodeValue, bencode


class ReleaseFixture(TypedDict):
    btih: str
    display_name: str
    group_name: str
    obsolete: bool
    is_metadata: bool
    torrent_size: int
    url: str


def release(key: str, group: str = "books", obsolete: bool = False) -> ReleaseFixture:
    return ReleaseFixture(
        btih=key,
        display_name=key + ".torrent",
        group_name=group,
        obsolete=obsolete,
        is_metadata=group == "metadata",
        torrent_size=100,
        url="https://example.org/" + key,
    )


class QueueTest(unittest.TestCase):
    def test_round_robin_includes_metadata_and_obsolete(self):
        records = {
            k: release(k, g, o)
            for k, g, o in [
                ("a", "books", False),
                ("b", "books", False),
                ("c", "metadata", False),
                ("d", "books", True),
                ("e", "books", False),
                ("f", "books", False),
            ]
        }
        q = mirror.queue(records, {"e"}, set(), {"f": 100})
        self.assertEqual(
            [heapq.heappop(q)[1][-1] for _ in range(len(q))], list("acbdf")
        )

    @unittest.skipUnless(shutil.which("aria2c"), "requires aria2c")
    def test_restart_repairs_missing_cache_without_fetching_twice(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        path = folder / "inventory.json"
        cache = folder / "cache"
        self.enterContext(patch.object(mirror, "CACHE", cache))
        self.enterContext(patch.object(mirror, "RESERVE", 0))
        self.enterContext(patch.object(archive_map, "DB", folder / "map.db"))
        info: dict[bytes, BencodeValue] = {
            b"name": b"sample",
            b"length": 3,
            b"piece length": 16384,
            b"pieces": hashlib.sha1(b"abc").digest(),
        }
        h = hashlib.sha1(bencode(info)).hexdigest()
        payload = bencode({b"info": info})
        path.write_text(json.dumps([release(h, "metadata")]))
        with patch.object(
            mirror,
            "fetch",
            side_effect=lambda row, target, stamp: target.write_bytes(payload),
        ) as fetch:
            mirror.run(path)
            mirror.run(path)
            self.assertEqual(fetch.call_count, 1)
            status = mirror.status(path)
            assert status is not None
            self.assertEqual(status["verified"], 1)
            (cache / (h + ".torrent")).unlink()
            status = mirror.status(path)
            assert status is not None
            self.assertEqual(status["verified"], 0)
            mirror.run(path)
            self.assertEqual(fetch.call_count, 2)
            status = mirror.status(path)
            assert status is not None
            self.assertEqual(status["verified"], 1)

    def test_duplicate_hashes_fail(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "inventory.json"
            path.write_text(json.dumps([release("a" * 40)] * 2))
            with self.assertRaises(ValueError):
                mirror.releases(path)
