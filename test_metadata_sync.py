import gzip
import hashlib
import io
import json
from pathlib import Path
import tempfile
import types
import unittest
from unittest.mock import patch

from metadata import Partition
import metadata_sync as sync


class SyncTest(unittest.TestCase):
    def fixture(self, family: str, shard: int, count: int) -> tuple[Partition, bytes]:
        lines = []
        for i in range(count):
            rid = f"oclc:{i}"
            data = dict(title_best="Stream token", author_best="Smith",
                        identifiers_unified=dict(aarecord_id=[rid], oclc=[str(i)]))
            source = dict(id=rid, file_unified_data=data)
            lines.append(json.dumps(dict(_index=f"{family}__{shard}", _id=rid, _source=source)))
        payload = gzip.compress(("\n".join(lines) + "\n").encode())
        name = f"{family}__{shard}.json.gz"
        part: Partition = dict(name=name, collection=family, rows=count, bytes=len(payload),
                               sha256=hashlib.sha256(payload).hexdigest(), parquet_parts=1)
        return part, payload

    def test_projection_receipt_covers_all_shards(self):
        projected = sync.projections()
        self.assertEqual(len(projected), 36)
        total = sum(projected.values())
        self.assertGreater(total, 240 * 1024**3)
        self.assertLess(total, 250 * 1024**3)

    def test_local_download_resume_search_and_status(self):
        family, shard, count = "aarecords", 7, 35
        part, payload = self.fixture(family, shard, count)
        root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "catalog"
        inputs = root.parent / "inputs"
        input_path = inputs / family / part["name"]
        input_path.parent.mkdir(parents=True)
        input_path.write_bytes(payload)
        with (
            patch.object(sync, "ordered_partitions", return_value=[part]),
            patch.object(sync, "projections", return_value={(family, shard): 1 << 20}),
            patch.object(sync, "RESERVE", 1),
            patch.object(sync, "SCRATCH_LIMIT", 1 << 20),
        ):
            before = sync.status(root)
            self.assertFalse(before["complete"])
            self.assertEqual(before["next_shard"], part["name"])
            self.assertTrue(before["fits"])
            self.assertEqual(sync.download(root=root, inputs=inputs, log=None), [part["name"]])
            after = sync.status(root)
            self.assertTrue(after["complete"])
            self.assertEqual(after["installed_rows"], count)
            self.assertEqual(after["installed_shards"], 1)
            self.assertEqual(after["projected_remaining_bytes"], 0)
            self.assertEqual(sync.download(root=root, inputs=inputs, log=None), [])
            hits = sync.search("oclc:19", root=root)
            self.assertEqual(len(hits), 1)
            self.assertEqual(hits[0]["source_shard"], shard)
            self.assertEqual(hits[0]["source_line"], 20)
            self.assertEqual(len(sync.search("Stream", root=root)), count)
            self.assertEqual(len(sync.search("Stream", offset=10, limit=10, root=root)), 10)
            self.assertEqual(list(sync.segments(root)), [(root / f"{family}__{shard}.db", sync.partition_prefix(part))])

    def test_download_blocks_when_space_does_not_fit(self):
        part, payload = self.fixture("aarecords_journals", 2, 10)
        root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "catalog"
        inputs = root.parent / "inputs"
        (inputs / part["name"]).parent.mkdir(parents=True)
        (inputs / part["name"]).write_bytes(payload)
        with (
            patch.object(sync, "ordered_partitions", return_value=[part]),
            patch.object(sync, "projections", return_value={("aarecords_journals", 2): 10**18}),
        ):
            with self.assertRaisesRegex(OSError, "Paused before"):
                sync.download(root=root, inputs=inputs, log=None)
        self.assertFalse((root / "aarecords_journals__2.db").exists())

    def test_bad_digest_does_not_publish(self):
        part, payload = self.fixture("aarecords_metadata", 3, 10)
        bad: Partition = {**part, "sha256": "0" * 64}
        root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "catalog"
        inputs = root.parent / "inputs"
        (inputs / bad["name"]).parent.mkdir(parents=True)
        (inputs / bad["name"]).write_bytes(payload)
        with (
            patch.object(sync, "ordered_partitions", return_value=[bad]),
            patch.object(sync, "projections", return_value={("aarecords_metadata", 3): 1 << 20}),
            patch.object(sync, "RESERVE", 1),
            patch.object(sync, "SCRATCH_LIMIT", 1 << 20),
        ):
            with self.assertRaisesRegex(ValueError, "SHA-256"):
                sync.download(root=root, inputs=inputs, log=None)
        self.assertFalse((root / "aarecords_metadata__3.db").exists())
        self.assertEqual([path.name for path in root.iterdir()], [".sync.lock"])

    def test_remote_source_and_length_check(self):
        part, payload = self.fixture("aarecords", 4, 5)

        class Headers:
            def get(self, name: str) -> str | None:
                return str(len(payload)) if name == "Content-Length" else None

        class Response:
            headers = Headers()

            def __init__(self, data: bytes) -> None:
                self.stream = io.BytesIO(data)

            def read(self, size: int, /) -> bytes:
                return self.stream.read(size)

            def __enter__(self) -> "Response":
                return self

            def __exit__(self, exc_type: type[BaseException] | None,
                         exc: BaseException | None, traceback: types.TracebackType | None) -> None:
                self.stream.close()

        response = Response(payload)
        with patch.object(sync.urllib.request, "urlopen", return_value=response) as request:
            with sync.open_source(part, None, 30) as stream:
                self.assertEqual(stream.read(1 << 20), payload)
            self.assertEqual(
                request.call_args.args[0].full_url,
                sync.RAW_BASE + f"/aarecords/{part['name']}",
            )
            self.assertEqual(request.call_args.kwargs["timeout"], 30)
        bad: Partition = {**part, "bytes": len(payload) + 1}
        response = Response(payload)
        with patch.object(sync.urllib.request, "urlopen", return_value=response):
            with self.assertRaisesRegex(ValueError, "Content-Length"):
                with sync.open_source(bad, None, 30) as stream:
                    stream.read(1)

    def test_status_rejects_corrupt_segment(self):
        part, _payload = self.fixture("aarecords", 5, 5)
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (root / "aarecords__5.db").write_bytes(b"not a database")
        with (
            patch.object(sync, "ordered_partitions", return_value=[part]),
            patch.object(sync, "projections", return_value={("aarecords", 5): 1 << 20}),
        ):
            with self.assertRaisesRegex(ValueError, "Invalid full metadata segment"):
                sync.status(root)
