from contextlib import redirect_stdout
import gzip
import hashlib
import http.client
import io
import json
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import types
import unittest
from unittest.mock import patch
import urllib.request

from metadata import Partition
import metadata_sync as sync


class FakeResponse:
    def __init__(self, data: bytes, *, status: int = 200,
                 headers: dict[str, str] | None = None) -> None:
        self.status = status
        self.headers = {} if headers is None else headers
        self.stream = io.BytesIO(data)

    def read(self, size: int, /) -> bytes:
        return self.stream.read(size)

    def __enter__(self) -> "FakeResponse":
        return self

    def close(self) -> None:
        self.stream.close()

    def __exit__(self, exc_type: type[BaseException] | None,
                 exc: BaseException | None, traceback: types.TracebackType | None) -> None:
        self.stream.close()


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

    def test_resumable_remote_download_after_drop(self):
        part, payload = self.fixture("aarecords", 4, 20)
        root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "catalog"
        split = len(payload) // 3
        requests: list[tuple[str, str | None]] = []

        def fake_urlopen(request: urllib.request.Request, timeout: int) -> FakeResponse:
            range_header = request.get_header("Range")
            requests.append((request.full_url, range_header))
            self.assertEqual(timeout, 30)
            if range_header is None:
                return FakeResponse(payload[:split], status=200,
                                    headers={"Content-Length": str(len(payload))})
            self.assertEqual(range_header, f"bytes={split}-")
            return FakeResponse(payload[split:], status=206,
                                headers={
                                    "Content-Length": str(len(payload) - split),
                                    "Content-Range": f"bytes {split}-{len(payload) - 1}/{len(payload)}",
                                })

        with (
            patch.object(sync.urllib.request, "urlopen", side_effect=fake_urlopen),
            patch.object(sync, "ordered_partitions", return_value=[part]),
            patch.object(sync, "projections", return_value={("aarecords", 4): 1 << 20}),
            patch.object(sync, "RESERVE", 1),
            patch.object(sync, "SCRATCH_LIMIT", 1 << 20),
            patch.object(sync.time, "sleep") as sleep,
        ):
            count = sync.download_shard(part, root, timeout=30, max_retries=2)
            self.assertEqual(count, 20)
            self.assertEqual(sync.search("oclc:19", root=root)[0]["source_line"], 20)
            self.assertEqual(len(sync.search("Stream", root=root)), 20)
        sleep.assert_called_once_with(5)
        self.assertEqual(requests, [
            (sync.RAW_BASE + f"/aarecords/{part['name']}", None),
            (sync.RAW_BASE + f"/aarecords/{part['name']}", f"bytes={split}-"),
        ])
        self.assertFalse(sync.staging_path(root, part).exists())
        self.assertTrue((root / "aarecords__4.db").is_file())

    def test_server_ignoring_range_restarts_from_zero(self):
        part, payload = self.fixture("aarecords", 4, 8)
        root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "catalog"
        stage = sync.staging_path(root, part)
        stage.parent.mkdir(parents=True)
        stage.write_bytes(payload[:7])
        requests: list[str | None] = []

        def fake_urlopen(request: urllib.request.Request, timeout: int) -> FakeResponse:
            requests.append(request.get_header("Range"))
            return FakeResponse(payload, status=200,
                                headers={"Content-Length": str(len(payload))})

        with (
            patch.object(sync.urllib.request, "urlopen", side_effect=fake_urlopen),
            patch.object(sync, "projections", return_value={("aarecords", 4): 1 << 20}),
            patch.object(sync, "RESERVE", 1),
            patch.object(sync, "SCRATCH_LIMIT", 1 << 20),
        ):
            self.assertEqual(sync.download_shard(part, root, timeout=30), 8)
        self.assertEqual(requests, ["bytes=7-"])
        self.assertFalse(stage.exists())
        self.assertTrue((root / "aarecords__4.db").is_file())

    def test_mid_build_range_refusal_restarts_from_zero(self):
        part, payload = self.fixture("aarecords", 4, 12)
        root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "catalog"
        split = len(payload) // 2
        ranges: list[str | None] = []
        full_requests = 0

        def fake_urlopen(request: urllib.request.Request, timeout: int) -> FakeResponse:
            nonlocal full_requests
            range_header = request.get_header("Range")
            ranges.append(range_header)
            if range_header is not None:
                return FakeResponse(payload, status=200,
                                    headers={"Content-Length": str(len(payload))})
            full_requests += 1
            data = payload[:split] if full_requests == 1 else payload
            return FakeResponse(data, status=200,
                                headers={"Content-Length": str(len(payload))})

        with (
            patch.object(sync.urllib.request, "urlopen", side_effect=fake_urlopen),
            patch.object(sync, "ordered_partitions", return_value=[part]),
            patch.object(sync, "projections", return_value={("aarecords", 4): 1 << 20}),
            patch.object(sync, "RESERVE", 1),
            patch.object(sync, "SCRATCH_LIMIT", 1 << 20),
            patch.object(sync.time, "sleep") as sleep,
        ):
            count = sync.download_shard(part, root, timeout=30)
            self.assertEqual(count, 12)
            self.assertEqual(len(sync.search("Stream", root=root)), 12)
        self.assertEqual(ranges, [None, f"bytes={split}-", None])
        self.assertEqual([call.args[0] for call in sleep.call_args_list], [5, 5])
        self.assertFalse(sync.staging_path(root, part).exists())




    def test_graceful_signals_print_notice_and_exit_by_signal(self):
        script = (
            "import time\n"
            "from metadata_sync import _graceful_signals\n"
            "with _graceful_signals():\n"
            "    print('ready', flush=True)\n"
            "    time.sleep(60)\n"
        )
        for sig in (signal.SIGINT, signal.SIGTERM):
            with self.subTest(signal=sig):
                process = subprocess.Popen(
                    [sys.executable, "-c", script],
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                    cwd=Path(__file__).resolve().parent,
                )
                try:
                    assert process.stdout is not None
                    assert process.stderr is not None
                    self.assertEqual(process.stdout.readline().strip(), "ready")
                    process.send_signal(sig)
                    self.assertEqual(process.wait(timeout=10), -sig)
                    notice = process.stderr.read()
                    self.assertIn("interrupted", notice)
                    self.assertIn("resume", notice)
                finally:
                    if process.poll() is None:
                        process.kill()
                        process.wait()
                    process.stdout.close()
                    process.stderr.close()

    def test_mid_flight_abort_keeps_stage_and_starts_no_followup(self):
        script = (
            "import sys, time\n"
            "from pathlib import Path\n"
            "import metadata_sync as sync\n"
            "root = Path(sys.argv[1])\n"
            "sync.status = lambda root: {'fits': True}\n"
            "def slow(part, root, inputs, **kwargs):\n"
            "    stage = sync.staging_path(root, part)\n"
            "    stage.parent.mkdir(parents=True, exist_ok=True)\n"
            "    stage.write_bytes(b'partial')\n"
            "    print('STARTED', flush=True)\n"
            "    time.sleep(60)\n"
            "    return 0\n"
            "sync.download_shard = slow\n"
            "with sync._graceful_signals():\n"
            "    sync.download(root=root, inputs=root.parent, limit=1, log=None)\n"
            "    print('DONE', flush=True)\n"
        )
        root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "catalog"
        process = subprocess.Popen(
            [sys.executable, "-c", script, str(root)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            cwd=Path(__file__).resolve().parent,
        )
        try:
            assert process.stdout is not None
            assert process.stderr is not None
            self.assertEqual(process.stdout.readline().strip(), "STARTED")
            process.send_signal(signal.SIGINT)
            self.assertEqual(process.wait(timeout=10), -signal.SIGINT)
            self.assertEqual(process.stdout.read(), "")
            notice = process.stderr.read()
            self.assertIn("interrupted", notice)
            self.assertIn("saved progress is kept", notice)
            self.assertIn("resume", notice)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
            process.stdout.close()
            process.stderr.close()
        stage = root / ".downloads" / "aarecords__0.json.gz.part"
        self.assertEqual(stage.read_bytes(), b"partial")
        self.assertFalse((root / "aarecords__0.db").exists())
        self.assertEqual(list(root.glob(".*.build-*")), [])

    def test_second_signal_forces_default_exit(self):
        script = (
            "import time\n"
            "from metadata_sync import _graceful_signals\n"
            "with _graceful_signals():\n"
            "    try:\n"
            "        print('ready', flush=True)\n"
            "        time.sleep(60)\n"
            "    finally:\n"
            "        print('CLEANING', flush=True)\n"
            "        time.sleep(60)\n"
        )
        process = subprocess.Popen(
            [sys.executable, "-c", script],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            cwd=Path(__file__).resolve().parent,
        )
        try:
            assert process.stdout is not None
            assert process.stderr is not None
            self.assertEqual(process.stdout.readline().strip(), "ready")
            process.send_signal(signal.SIGINT)
            self.assertEqual(process.stdout.readline().strip(), "CLEANING")
            process.send_signal(signal.SIGTERM)
            self.assertEqual(process.wait(timeout=10), -signal.SIGTERM)
            self.assertNotIn("Traceback", process.stderr.read())
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
            process.stdout.close()
            process.stderr.close()

    def test_download_help_documents_workers_and_interruption(self):
        result = subprocess.run(
            [sys.executable, str(Path(__file__).resolve().parent / "metadata_sync.py"),
             "download", "--help"],
            capture_output=True, text=True, check=False,
        )
        self.assertEqual(result.returncode, 0)
        self.assertIn("--workers", result.stdout)
        self.assertIn("Ctrl-C", result.stdout)
        self.assertIn("second signal forces exit", result.stdout)
        self.assertIn("130 for SIGINT", result.stdout)

    def test_worker_reports_http_exception(self):
        part, _payload = self.fixture("aarecords", 0, 1)
        root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "catalog"
        argv = [
            "--name", part["name"], "--collection", part["collection"],
            "--rows", str(part["rows"]), "--bytes", str(part["bytes"]),
            "--sha256", part["sha256"], "--parquet-parts", str(part["parquet_parts"]),
            "--root", str(root), "--timeout", "30",
        ]
        output = io.StringIO()
        with (
            patch.object(sync, "download_shard",
                         side_effect=http.client.HTTPException("boom")),
            redirect_stdout(output),
        ):
            self.assertEqual(sync._worker_main(argv), 1)
        fields = json.loads(output.getvalue())
        self.assertEqual(fields["error"], "other")
        self.assertEqual(fields["detail"], "HTTPException")
        self.assertEqual(fields["message"], "boom")

    def test_projection_scale_calibrates_from_installed_segments(self):
        part, _payload = self.fixture("aarecords", 0, 1)
        root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "catalog"
        root.mkdir()
        path = sync.segment_path(root, part)
        path.write_bytes(b"x" * (1 << 20))
        stat = path.stat()
        actual = max(stat.st_size, stat.st_blocks * 512)
        with patch.object(sync, "ordered_partitions", return_value=[part]):
            scale = sync._projection_scale(root, {("aarecords", 0): 2 << 20})
            capped = sync._projection_scale(root, {("aarecords", 0): actual})
            empty = sync._projection_scale(root.parent / "missing", {})
        self.assertLess(scale, 1.0)
        self.assertAlmostEqual(scale, actual / (2 << 20) + 0.02)
        self.assertEqual(capped, 1.0)
        self.assertEqual(empty, 1.0)

    def test_build_output_and_scratch_accounting_credit_disk_usage(self):
        part, _payload = self.fixture("aarecords_metadata", 0, 1)
        root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "catalog"
        folder = root / f".{sync.segment_path(root, part).name}.build-test"
        folder.mkdir(parents=True)
        (folder / "build.db").write_bytes(b"x" * (1 << 20))
        scratch = folder / ".compact-runs-test"
        scratch.mkdir()
        run = scratch / "run.bin"
        run.write_bytes(b"x" * (2 << 20))
        info = (folder / "build.db").stat()
        expected = max(info.st_size, info.st_blocks * 512)
        run_info = run.stat()
        expected_scratch = max(run_info.st_size, run_info.st_blocks * 512)
        self.assertEqual(sync._part_build_bytes(root, part), expected)
        self.assertEqual(sync._part_scratch_bytes(root, part), expected_scratch)
        scaled = {("aarecords_metadata", 0): 1 << 20}
        process = subprocess.Popen([sys.executable, "-c", "pass"], text=True)
        try:
            active = {part["name"]: sync._ActiveWorker(part, process)}
            with (
                patch.object(sync, "SCRATCH_LIMIT", 4 << 20),
                patch.object(sync, "RESERVE", 1),
                patch.object(sync, "SAFETY_MARGIN", 2),
                patch.object(sync.shutil, "disk_usage",
                             return_value=types.SimpleNamespace(free=100 << 20)),
            ):
                staging, scratch, built = sync._active_demand(root, active, scaled)
                self.assertEqual(staging, part["bytes"])
                self.assertEqual(scratch, (4 << 20) - expected_scratch)
                self.assertEqual(built, min(expected, 1 << 20))
                _free, required = sync._launch_requirement(
                    part, active, root, remaining_projection=10 << 20, scaled=scaled,
                )
            self.assertEqual(
                required,
                (9 << 20) + 1 + (4 << 20) - expected_scratch + (4 << 20)
                + 2 + 2 * part["bytes"],
            )
            (folder / "build.db").unlink()
            sync.segment_path(root, part).write_bytes(b"x")
            staging, scratch, built = sync._active_demand(root, active, scaled)
            self.assertEqual((staging, scratch, built), (0, 0, 1 << 20))
        finally:
            process.wait()

    def test_active_requirement_measures_stage_before_free_space(self):
        part, payload = self.fixture("aarecords_metadata", 0, 1)
        root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "catalog"
        stage = sync.staging_path(root, part)
        stage.parent.mkdir(parents=True)
        stage.write_bytes(payload)
        process = subprocess.Popen([sys.executable, "-c", "pass"], text=True)
        try:
            active = {part["name"]: sync._ActiveWorker(part, process)}
            free = 1 + 2 + (1 << 20) + 1
            with (
                patch.object(sync, "SCRATCH_LIMIT", 1 << 20),
                patch.object(sync, "RESERVE", 1),
                patch.object(sync, "SAFETY_MARGIN", 2),
            ):
                def racing_disk_usage(_path: Path) -> types.SimpleNamespace:
                    stage.unlink()
                    return types.SimpleNamespace(free=free)

                with patch.object(sync.shutil, "disk_usage", side_effect=racing_disk_usage):
                    got_free, required = sync._active_requirement(
                        root, active, remaining_projection=0,
                        scaled={("aarecords_metadata", 0): 1 << 20},
                    )
            self.assertFalse(stage.exists())
            self.assertEqual(got_free, free)
            self.assertEqual(required, 1 + (1 << 20) + 2)
            self.assertGreaterEqual(got_free, required)
        finally:
            process.wait()

    def test_published_segment_releases_active_stage_and_scratch_requirement(self):
        part, payload = self.fixture("aarecords_metadata", 0, 1)
        root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "catalog"
        stage = sync.staging_path(root, part)
        stage.parent.mkdir(parents=True)
        stage.write_bytes(b"partial")
        sync.segment_path(root, part).write_bytes(b"published")
        process = subprocess.Popen([sys.executable, "-c", "pass"], text=True)
        try:
            active = {part["name"]: sync._ActiveWorker(part, process)}
            free = 3
            with (
                patch.object(sync, "SCRATCH_LIMIT", 1 << 20),
                patch.object(sync, "RESERVE", 1),
                patch.object(sync, "SAFETY_MARGIN", 2),
                patch.object(sync.shutil, "disk_usage",
                             return_value=types.SimpleNamespace(free=free)),
            ):
                got_free, required = sync._active_requirement(
                    root, active, remaining_projection=0,
                    scaled={("aarecords_metadata", 0): 1 << 20},
                )
            self.assertEqual(got_free, free)
            self.assertEqual(required, 1 + 2)
            self.assertGreaterEqual(got_free, required)
        finally:
            process.wait()

    def test_cleanup_failure_is_reported_without_raising(self):
        part, _payload = self.fixture("aarecords", 0, 1)
        root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "catalog"
        build = root / ".aarecords__0.db.build-stale"
        build.mkdir(parents=True)
        messages: list[str] = []
        with patch.object(sync.shutil, "rmtree", side_effect=PermissionError("denied")):
            sync._clear_part_builds(root, part, messages.append)
        self.assertEqual(len(messages), 1)
        self.assertIn("denied", messages[0])

    def test_parallel_local_downloads_resume_and_limit(self):
        family = "aarecords"
        parts = [self.fixture(family, shard, count)[0]
                 for shard, count in ((7, 24), (8, 25), (9, 26))]
        payloads = [self.fixture(family, shard, count)[1]
                    for shard, count in ((7, 24), (8, 25), (9, 26))]
        root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "catalog"
        inputs = root.parent / "inputs"
        for part, payload in zip(parts, payloads, strict=True):
            path = inputs / family / part["name"]
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(payload)
        projected = {(family, shard): 1 << 20 for shard in (7, 8, 9)}
        with (
            patch.object(sync, "ordered_partitions", return_value=parts),
            patch.object(sync, "projections", return_value=projected),
        ):
            completed = sync.download(root=root, inputs=inputs, workers=3,
                                      max_segment_bytes=1 << 20, log=None)
            self.assertEqual(completed, [part["name"] for part in parts])
            self.assertEqual(sync.download(root=root, inputs=inputs, workers=3,
                                           max_segment_bytes=1 << 20, log=None), [])
            for part in parts:
                self.assertTrue((root / part["name"].removesuffix(".json.gz")).with_suffix(".db").is_file())
            self.assertEqual(len(sync.search("oclc:19", root=root)), 3)
        root2 = Path(self.enterContext(tempfile.TemporaryDirectory())) / "catalog2"
        with (
            patch.object(sync, "ordered_partitions", return_value=parts),
            patch.object(sync, "projections", return_value=projected),
        ):
            completed = sync.download(root=root2, inputs=inputs, workers=3, limit=2,
                                      max_segment_bytes=1 << 20, log=None)
            self.assertEqual(completed, [parts[0]["name"], parts[1]["name"]])
            self.assertFalse((root2 / "aarecords__9.db").exists())

    def test_parallel_worker_error_propagates(self):
        family = "aarecords"
        part_a, payload_a = self.fixture(family, 7, 10)
        part_b, payload_b = self.fixture(family, 8, 10)
        bad: Partition = {**part_b, "sha256": "0" * 64}
        root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "catalog"
        inputs = root.parent / "inputs"
        (inputs / family).mkdir(parents=True)
        (inputs / part_a["name"]).write_bytes(payload_a)
        (inputs / bad["name"]).write_bytes(payload_b)
        projected = {(family, 7): 1 << 20, (family, 8): 1 << 20}
        with (
            patch.object(sync, "ordered_partitions", return_value=[part_a, bad]),
            patch.object(sync, "projections", return_value=projected),
        ):
            with self.assertRaisesRegex(ValueError, "SHA-256"):
                sync.download(root=root, inputs=inputs, workers=2,
                              max_segment_bytes=1 << 20, log=None)
        self.assertFalse((root / "aarecords__8.db").exists())

    def test_partial_stage_survives_build_failure(self):
        part, payload = self.fixture("aarecords_metadata", 3, 10)
        root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "catalog"
        stage = sync.staging_path(root, part)
        split = len(payload) // 2
        stage.parent.mkdir(parents=True)
        stage.write_bytes(payload[:split])

        def fake_urlopen(request: urllib.request.Request, timeout: int) -> FakeResponse:
            self.assertEqual(request.get_header("Range"), f"bytes={split}-")
            return FakeResponse(payload[split:], status=206,
                                headers={
                                    "Content-Length": str(len(payload) - split),
                                    "Content-Range": f"bytes {split}-{len(payload) - 1}/{len(payload)}",
                                })

        def failing_import(stream: sync._StagedStream, *args: object, **kwargs: object) -> int:
            while stream.read(1 << 20):
                pass
            raise OSError("build failed")

        with (
            patch.object(sync.urllib.request, "urlopen", side_effect=fake_urlopen),
            patch.object(sync, "projections", return_value={("aarecords_metadata", 3): 1 << 20}),
            patch.object(sync, "RESERVE", 1),
            patch.object(sync, "SCRATCH_LIMIT", 1 << 20),
        ):
            with patch.object(sync.compact, "import_stream", side_effect=failing_import):
                with self.assertRaisesRegex(OSError, "build failed"):
                    sync.download_shard(part, root, timeout=30)
            self.assertEqual(stage.read_bytes(), payload)
            with patch.object(sync.urllib.request, "urlopen",
                              side_effect=AssertionError("network must not be used")):
                self.assertEqual(sync.download_shard(part, root, timeout=30), 10)
        self.assertFalse(stage.exists())
        self.assertTrue((root / "aarecords_metadata__3.db").is_file())

    def test_close_closes_all_handles_after_writer_error(self):
        part, payload = self.fixture("aarecords", 4, 5)
        root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "catalog"
        stage = sync.staging_path(root, part)
        stage.parent.mkdir(parents=True)
        split = len(payload) // 2
        stage.write_bytes(payload[:split])
        response = FakeResponse(payload[split:], status=206,
                                headers={
                                    "Content-Length": str(len(payload) - split),
                                    "Content-Range": f"bytes {split}-{len(payload) - 1}/{len(payload)}",
                                })
        with patch.object(sync, "_open_response", return_value=(response, split)):
            stream = sync._StagedStream(part, stage, timeout=30, max_retries=None,
                                        byte_progress=None, log=None)
        reader = stream.reader
        writer = stream.writer
        self.assertIsNotNone(reader)
        self.assertIsNotNone(writer)
        assert writer is not None
        original_close = writer.close

        def failing_close() -> None:
            original_close()
            raise OSError("flush failed")

        with patch.object(writer, "close", side_effect=failing_close):
            with self.assertRaisesRegex(OSError, "flush failed"):
                stream.close()
        assert reader is not None
        self.assertTrue(reader.closed)
        self.assertTrue(response.stream.closed)
        self.assertIsNone(stream.reader)
        self.assertIsNone(stream.writer)
        self.assertIsNone(stream.response)

    def test_retry_limit_keeps_partial_for_resume(self):
        part, payload = self.fixture("aarecords", 4, 5)
        root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "catalog"
        split = len(payload) // 2
        calls = 0

        def fake_urlopen(request: urllib.request.Request, timeout: int) -> FakeResponse:
            nonlocal calls
            calls += 1
            if request.get_header("Range") is None:
                return FakeResponse(payload[:split], status=200,
                                    headers={"Content-Length": str(len(payload))})
            return FakeResponse(b"", status=206,
                                headers={
                                    "Content-Length": str(len(payload) - split),
                                    "Content-Range": f"bytes {split}-{len(payload) - 1}/{len(payload)}",
                                })

        with (
            patch.object(sync.urllib.request, "urlopen", side_effect=fake_urlopen),
            patch.object(sync, "projections", return_value={("aarecords", 4): 1 << 20}),
            patch.object(sync, "RESERVE", 1),
            patch.object(sync, "SCRATCH_LIMIT", 1 << 20),
            patch.object(sync.time, "sleep") as sleep,
        ):
            with self.assertRaises(EOFError):
                sync.download_shard(part, root, timeout=30, max_retries=1)
        self.assertEqual(calls, 2)
        sleep.assert_called_once_with(5)
        stage = sync.staging_path(root, part)
        self.assertEqual(stage.read_bytes(), payload[:split])
        self.assertFalse((root / "aarecords__4.db").exists())

    def test_staged_file_skips_network_and_survives_build_failure(self):
        part, payload = self.fixture("aarecords_metadata", 3, 10)
        root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "catalog"
        stage = sync.staging_path(root, part)
        stage.parent.mkdir(parents=True)
        stage.write_bytes(payload)
        with (
            patch.object(sync.urllib.request, "urlopen",
                         side_effect=AssertionError("network must not be used")),
            patch.object(sync, "projections", return_value={("aarecords_metadata", 3): 1 << 20}),
            patch.object(sync, "RESERVE", 1),
            patch.object(sync, "SCRATCH_LIMIT", 1 << 20),
        ):
            with patch.object(sync.compact, "import_stream", side_effect=OSError("build failed")):
                with self.assertRaisesRegex(OSError, "build failed"):
                    sync.download_shard(part, root, timeout=30)
            self.assertEqual(stage.read_bytes(), payload)
            self.assertFalse((root / "aarecords_metadata__3.db").exists())
            self.assertEqual(sync.download_shard(part, root, timeout=30), 10)
        self.assertFalse(stage.exists())
        self.assertTrue((root / "aarecords_metadata__3.db").is_file())

    def test_corrupt_complete_stage_is_removed(self):
        part, payload = self.fixture("aarecords", 4, 5)
        root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "catalog"
        stage = sync.staging_path(root, part)
        stage.parent.mkdir(parents=True)
        stage.write_bytes(b"\0" * len(payload))
        with patch.object(sync.urllib.request, "urlopen",
                          side_effect=AssertionError("network must not be used")):
            with self.assertRaisesRegex(ValueError, "SHA-256"):
                sync.download_shard(part, root, timeout=30)
        self.assertFalse(stage.exists())
        self.assertFalse((root / "aarecords__4.db").exists())

    def test_remote_length_and_range_checks(self):
        part, payload = self.fixture("aarecords", 4, 5)
        root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "catalog"

        def bad_length(request: urllib.request.Request, timeout: int) -> FakeResponse:
            return FakeResponse(payload, status=200,
                                headers={"Content-Length": str(len(payload) + 1)})

        with patch.object(sync.urllib.request, "urlopen", side_effect=bad_length) as request:
            with self.assertRaisesRegex(ValueError, "Content-Length"):
                sync.download_shard(part, root, timeout=30)
            self.assertEqual(request.call_args.kwargs["timeout"], 30)
        stage = sync.staging_path(root, part)
        stage.parent.mkdir(parents=True, exist_ok=True)
        stage.write_bytes(payload[:5])

        def bad_range(request: urllib.request.Request, timeout: int) -> FakeResponse:
            return FakeResponse(payload[5:], status=206,
                                headers={
                                    "Content-Length": str(len(payload) - 5),
                                    "Content-Range": f"bytes 0-{len(payload) - 1}/{len(payload)}",
                                })

        with patch.object(sync.urllib.request, "urlopen", side_effect=bad_range):
            with self.assertRaisesRegex(ValueError, "Content-Range"):
                sync.download_shard(part, root, timeout=30)
        self.assertEqual(stage.read_bytes(), payload[:5])
        self.assertEqual(sync._parse_content_range("bytes 5-9/10"), (5, 9, 10))
        for invalid in ("items 5-9/10", "bytes 5-9/*", "bytes 9-5/10", "bytes 5-10/10", "bytes 5/10"):
            with self.assertRaises(ValueError):
                sync._parse_content_range(invalid)

    def test_status_reports_staging_allowance(self):
        part, payload = self.fixture("aarecords", 5, 5)
        root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "catalog"
        stage = sync.staging_path(root, part)
        stage.parent.mkdir(parents=True)
        stage.write_bytes(payload[:10])
        with (
            patch.object(sync, "ordered_partitions", return_value=[part]),
            patch.object(sync, "projections", return_value={("aarecords", 5): 1 << 20}),
            patch.object(sync, "RESERVE", 1),
            patch.object(sync, "SCRATCH_LIMIT", 1 << 20),
        ):
            report = sync.status(root)
        self.assertEqual(report["staged_bytes"], 10)
        self.assertEqual(report["staging_bytes"], len(payload) - 10)
        self.assertEqual(report["required_bytes"],
                         (1 << 20) + 1 + (1 << 20) + len(payload) - 10)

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
