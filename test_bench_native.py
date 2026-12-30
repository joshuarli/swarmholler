import gzip
import json
import tempfile
import unittest
from pathlib import Path

import bench_native as bench


class FixtureTest(unittest.TestCase):
    def test_repeatable_compressed_fixture_and_ground_truth(self):
        with tempfile.TemporaryDirectory() as directory:
            a, b = (Path(directory) / name for name in ("one.gz", "two.gz"))
            first = bench.write_fixture(a, 100)
            second = bench.write_fixture(b, 100)
            self.assertEqual(first, second)
            self.assertEqual(a.read_bytes(), b.read_bytes())
            with gzip.open(a, "rt") as stream:
                rows = [json.loads(line) for line in stream]
            self.assertEqual(len(rows), 100)
            self.assertEqual(rows[0]["_id"], rows[4]["_id"])
            self.assertNotEqual(rows[0]["_id"], rows[1]["_id"])
            self.assertEqual(rows[2]["_source"]["file_unified_data"]["title_best"], "雪 解氷 自然")

    def test_allocation_counts_one_published_hardlink(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            a, b = root / "a", root / "b"
            a.write_bytes(b"x" * 4096)
            b.hardlink_to(a)
            self.assertEqual(bench.allocations(root), (4096, a.stat().st_blocks * 512))
