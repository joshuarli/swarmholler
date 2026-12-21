import errno
import gzip
import hashlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from typing import NotRequired, TypedDict
from unittest.mock import patch

import native_aa as aa


class SampleFile(TypedDict):
    title_best: str
    author_best: str
    identifiers_unified: dict[str, list[str]]
    classifications_unified: NotRequired[dict[str, list[str]]]


class SampleLink(TypedDict):
    source_type: str
    source_record: dict[str, str | int]


class SampleSource(TypedDict):
    file_unified_data: SampleFile
    additional_SLOW_DATA_IMPORTS_FOR_DUMPS: NotRequired[dict[str, list[dict[str, str | int]]]]
    source_records: NotRequired[list[SampleLink]]


class SampleRecord(TypedDict):
    _id: str
    _source: SampleSource


class NativeTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.enterContext(patch.object(aa, "DB", self.root / "test.db"))
        self.sample: SampleRecord = {
            "_id": "md5:" + "c" * 32,
            "_source": {
                "file_unified_data": {
                    "title_best": "Algebra",
                    "author_best": "Noether",
                    "identifiers_unified": {"doi": ["10.1234/Test", "10.1234/alt"]},
                },
                "additional_SLOW_DATA_IMPORTS_FOR_DUMPS": {
                    "torrent_paths": [
                        {
                            "torrent_path": "foo.torrent",
                            "file_level1": "a.zip",
                            "file_level2": "b.pdf",
                            "byte_offset": 42,
                        }
                    ]
                },
            },
        }

    def shard(self, text: str) -> Path:
        path = self.root / "data.gz"
        path.write_bytes(gzip.compress(text.encode()))
        return path

    def test_lookup(self):
        p = self.shard(json.dumps(self.sample) + "\n")
        self.assertEqual(aa.add(p), 1)
        self.assertEqual(aa.add(p), 0)
        hit = aa.search(title="alg*", author="Noether")[0]
        self.assertEqual(hit["md5"], "c" * 32)
        self.assertEqual(
            hit["torrent_paths"],
            [{"torrent_path": "foo.torrent", "collection": "", "file_level1": "a.zip",
              "file_level2": "b.pdf", "byte_offset": 42}],
        )
        for term in (
            "https://doi.org/10.1234/TEST",
            "10.1234/ALT",
            "c" * 32,
            self.sample["_id"],
        ):
            self.assertEqual(aa.search(term), [hit])
        self.sample["_id"] = "doi:10.5666/abc"
        self.assertEqual(aa.add(self.shard(json.dumps([self.sample]))), 1)
        self.assertEqual(aa.search("10.5666/abc")[0]["md5"], "")
        self.assertEqual(len(aa.search("Algebra", offset=1)), 1)

    def test_rollback(self):
        bad = self.shard(json.dumps(self.sample) + "\n{")
        with self.assertRaises(ValueError):
            aa.add(bad)
        self.assertFalse(aa.DB.exists())
        aa.add(self.shard(json.dumps(self.sample)))
        self.sample["_id"] = "md5:" + "a" * 32
        with self.assertRaises(ValueError):
            aa.add(self.shard(json.dumps(self.sample) + "\n{"))
        self.assertEqual(len(aa.search("Algebra")), 1)

    def test_hash_bound_links(self):
        src = self.sample["_source"]
        del src["additional_SLOW_DATA_IMPORTS_FOR_DUMPS"]
        src["file_unified_data"]["classifications_unified"] = {
            "torrent": ["a/demo.torrent", "a/other.torrent"]
        }
        src["source_records"] = [
            {
                "source_type": "lgli_file",
                "source_record": {"md5": "c" * 32, "scimag_id": 2430694},
            },
            {
                "source_type": "lgli_file",
                "source_record": {"md5": "b" * 32, "scimag_id": 123},
            },
            {
                "source_type": "aac_zlib3_book",
                "source_record": {
                    "md5": "c" * 32,
                    "file_data_folder": "demo",
                    "file_aacid": "chosen",
                },
            },
            {
                "source_type": "aac_zlib3_book",
                "source_record": {
                    "md5_reported": "c" * 32,
                    "file_data_folder": "other",
                    "file_aacid": "not-verified",
                },
            },
        ]
        aa.add(self.shard(json.dumps(self.sample)))
        row = aa.search("c" * 32)[0]
        self.assertEqual(row["scimag_id"], 2430694)
        self.assertEqual(
            row["torrent_paths"],
            [{"torrent_path": "a/demo.torrent", "collection": "", "file_level1": "chosen",
              "file_level2": ""},
             {"torrent_path": "a/other.torrent", "collection": "", "file_level1": "",
              "file_level2": ""}],
        )

    def test_independent_shards(self):
        for idx in range(2):
            f = self.root / f"aarecords_journals__{idx}.json.gz"
            self.sample["_id"] = "md5:" + str(idx) * 32
            f.write_bytes(gzip.compress(json.dumps(self.sample).encode() + b"\n"))
            self.assertEqual(aa.import_shard(f), 1)
        self.assertEqual(len(aa.search("Algebra")), 2)
        self.assertEqual(aa.search("Algebra", offset=1, limit=1)[0]["md5"], "1" * 32)
        self.assertEqual(len(aa.search("10.1234/alt")), 2)
        self.assertEqual(len(aa.search("0" * 32)), 1)
        f = self.root / "aarecords_journals__2.json.gz"
        f.write_bytes(b"broken")
        with self.assertRaises((ValueError, OSError, EOFError)):
            aa.import_shard(f)
        self.assertEqual(len(list(aa.databases())), 2)

    def test_nested_source_files_require_hash_agreement(self):
        digest = "e" * 32
        src = {
            "source_records": [
                {
                    "source_type": "ia_record",
                    "source_record": {
                        "requested_key": "md5",
                        "requested_value": digest,
                        "aa_ia_file": {
                            "data_folder": "collection/ia",
                            "aacid": "ia-file",
                        },
                    },
                },
                {
                    "source_type": "aac_upload",
                    "source_record": {
                        "md5": digest,
                        "files": [
                            {
                                "aacid": "correct",
                                "data_folder": "upload",
                                "metadata": {"md5": digest},
                            },
                            {
                                "aacid": "different",
                                "data_folder": "upload",
                                "metadata": {"md5": "f" * 32},
                            },
                        ],
                    },
                },
                {
                    "source_type": "aac_hathi",
                    "source_record": {
                        "requested_key": "md5_reported",
                        "requested_value": digest,
                        "aac_file": {"aacid": "skip", "data_folder": "hathi"},
                    },
                },
            ]
        }
        _, files = aa.source_links(src, bytes.fromhex(digest))
        self.assertEqual(
            files, {"ia.torrent": {"ia-file"}, "upload.torrent": {"correct"}}
        )

    def test_local_shard_replay_and_conflicting_source(self):
        path = self.root / "aarecords__0.json.gz"
        path.write_bytes(gzip.compress((json.dumps(self.sample) + "\n").encode()))
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        self.assertEqual(aa.import_shard(path, expected_sha256=digest), 1)
        self.assertEqual(aa.import_shard(path, expected_sha256=digest), 0)
        self.assertEqual(len(list(aa.databases())), 1)
        self.sample["_id"] = "md5:" + "d" * 32
        path.write_bytes(gzip.compress((json.dumps(self.sample) + "\n").encode()))
        with self.assertRaisesRegex(ValueError, "Different metadata"):
            aa.import_shard(path)
        self.assertEqual(len(aa.search("Algebra")), 1)
        self.assertTrue(path.is_file())

    def test_shard_budget_failure_keeps_existing_database(self):
        first = self.root / "aarecords__0.json.gz"
        first.write_bytes(gzip.compress((json.dumps(self.sample) + "\n").encode()))
        self.assertEqual(aa.import_shard(first, max_db_bytes=1024**2), 1)
        known_good = aa.DB.read_bytes()
        second = self.root / "aarecords__1.json.gz"
        self.sample["_id"] = "md5:" + "b" * 32
        second.write_bytes(gzip.compress((json.dumps(self.sample) + "\n").encode()))
        with self.assertRaisesRegex(OSError, "limit or filesystem full"):
            aa.import_shard(second, max_db_bytes=4096)
        with self.assertRaisesRegex(OSError, "Insufficient free space"):
            aa.import_shard(second, max_db_bytes=1024**2, min_free_bytes=10**15)
        self.assertEqual(aa.DB.read_bytes(), known_good)
        self.assertEqual(list(aa.databases()), [aa.DB])
        self.assertEqual(len(aa.search("Algebra")), 1)
        self.assertTrue(second.is_file())
        self.assertEqual(aa.import_shard(second, max_db_bytes=1024**2), 1)
        self.assertEqual(len(aa.search("Algebra")), 2)

    def test_opt_in_limits_and_truncated_input_do_not_publish(self):
        path = self.root / "aarecords__0.json.gz"
        valid = gzip.compress((json.dumps(self.sample) + "\n").encode())
        path.write_bytes(valid)
        with self.assertRaisesRegex(ValueError, "SHA-256"):
            aa.import_shard(path, expected_sha256="0" * 64)
        with self.assertRaisesRegex(ValueError, "record exceeds"):
            aa.import_shard(path, max_record_bytes=32)
        path.write_bytes(gzip.compress(("[\n" + json.dumps(self.sample) + "\n]").encode()))
        with self.assertRaisesRegex(ValueError, "array exceeds"):
            aa.import_shard(path, max_record_bytes=len(json.dumps(self.sample)) + 1)
        path.write_bytes(valid[:-1])
        with self.assertRaises(EOFError):
            aa.import_shard(path)
        self.assertFalse(aa.DB.exists())
        self.assertEqual(list(self.root.iterdir()), [path])
        path.write_bytes(valid)
        self.assertEqual(aa.import_shard(path), 1)

    def test_uncertain_publish_is_readable_and_safe_to_retry(self):
        path = self.root / "aarecords__0.json.gz"
        path.write_bytes(gzip.compress((json.dumps(self.sample) + "\n").encode()))
        with patch.object(aa.os, "link", side_effect=OSError("before publication")):
            with self.assertRaisesRegex(OSError, "before publication"):
                aa.import_shard(path)
        self.assertFalse(aa.DB.exists())
        self.assertTrue(path.is_file())

        with patch.object(aa.os, "fsync", side_effect=[None, OSError("after publication")]):
            with self.assertRaisesRegex(OSError, "after publication"):
                aa.import_shard(path)
        self.assertEqual(len(aa.search("Algebra")), 1)
        self.assertEqual(aa.import_shard(path), 0)
        self.assertEqual(list(aa.databases()), [aa.DB])
        self.assertTrue(path.is_file())

    def test_stream_refuses_changed_and_truncated_bytes_without_publication(self):
        name = "aarecords_journals__0.json.gz"
        good = gzip.compress((json.dumps(self.sample) + "\n").encode())
        correct = hashlib.sha256(good).hexdigest()
        with self.assertRaisesRegex(ValueError, "SHA-256 does not match"):
            aa.import_stream(io.BytesIO(good), name, expected_sha256="0"*64, max_db_bytes=1024**2)
        with self.assertRaises(EOFError):
            aa.import_stream(io.BytesIO(good[:-2]), name, expected_sha256=correct, max_db_bytes=1024**2)
        with self.assertRaisesRegex(OSError, "limit or filesystem full"):
            aa.import_stream(io.BytesIO(good), name, expected_sha256=correct, max_db_bytes=4096)
        self.assertEqual(list(self.root.iterdir()), [])
        self.assertEqual(aa.import_stream(io.BytesIO(good), name, expected_sha256=correct, max_db_bytes=1024**2), 1)
        self.assertEqual(len(aa.search("Algebra")), 1)
        self.assertEqual(list(self.root.iterdir()), [aa.DB])
        self.assertEqual(aa.import_stream(io.BytesIO(), name, expected_sha256=correct, max_db_bytes=1024**2), 0)

    def test_stream_admission_refuses_before_reading(self):
        name = "aarecords__0.json.gz"
        class ForbiddenRead:
            def read(self, _size: int, /) -> bytes:
                raise AssertionError("admission must reject before first read")
        for shard, digest, budget in [
            ("../aarecords__0.json.gz", "1"*64, 2**20),
            (name, "short", 2**20),
            (name, "1"*64, None),
        ]:
            with self.assertRaises(ValueError):
                aa.import_stream(ForbiddenRead(), shard, expected_sha256=digest, max_db_bytes=budget)
        with self.assertRaisesRegex(OSError, "Insufficient free space"):
            aa.import_stream(ForbiddenRead(), name, expected_sha256="1"*64, max_db_bytes=2**20,
                             min_free_bytes=10**15)
        self.assertEqual(list(self.root.iterdir()), [])

    def test_stream_checks_every_gzip_member_and_padding_to_eof(self):
        name = "aarecords__9.json.gz"
        first = gzip.compress((json.dumps(self.sample) + "\n").encode())
        self.sample["_id"] = "md5:" + "d"*32
        second = gzip.compress((json.dumps(self.sample) + "\n").encode())
        payload = first + second + b"\0"*32
        cap = 1024**2
        with self.assertRaisesRegex(ValueError, "SHA-256 does not match"):
            aa.import_stream(io.BytesIO(payload), name,
                             expected_sha256=hashlib.sha256(first).hexdigest(), max_db_bytes=cap)
        self.assertEqual(list(self.root.iterdir()), [])
        bad_trailer = first + second[:-8] + bytes([second[-8] ^ 1]) + second[-7:]
        with self.assertRaises(gzip.BadGzipFile):
            aa.import_stream(io.BytesIO(bad_trailer), name,
                             expected_sha256=hashlib.sha256(bad_trailer).hexdigest(), max_db_bytes=cap)
        self.assertEqual(list(self.root.iterdir()), [])

        class ForwardOnly:
            def __init__(self, data: bytes) -> None:
                self.buffer = io.BytesIO(data)
                self.saw_eof = False

            def read(self, size: int, /) -> bytes:
                if size < 0:
                    raise AssertionError("negative reads would materialize the input")
                result = self.buffer.read(size)
                if not result and size > 0:
                    self.saw_eof = True
                return result

        source = ForwardOnly(payload)
        self.assertEqual(aa.import_stream(source, name,
                                         expected_sha256=hashlib.sha256(payload).hexdigest(),
                                         max_db_bytes=cap), 2)
        self.assertTrue(source.saw_eof)
        self.assertFalse(source.buffer.closed)
        self.assertEqual(source.buffer.tell(), len(payload))
        self.assertEqual(len(aa.search("Algebra")), 2)

    def test_stream_ignores_unpublished_stage_on_enospc(self):
        good = gzip.compress((json.dumps(self.sample) + "\n").encode())
        digest = hashlib.sha256(good).hexdigest()
        name = "aarecords__9.json.gz"
        with patch.object(aa.os, "link", side_effect=OSError(errno.ENOSPC, "injected disk exhaustion")):
            with self.assertRaises(OSError) as failed:
                aa.import_stream(io.BytesIO(good), name, expected_sha256=digest, max_db_bytes=2**20)
        self.assertEqual(failed.exception.errno, errno.ENOSPC)
        self.assertEqual(list(self.root.iterdir()), [])
        self.assertEqual(aa.import_stream(io.BytesIO(good), name, expected_sha256=digest, max_db_bytes=2**20), 1)
