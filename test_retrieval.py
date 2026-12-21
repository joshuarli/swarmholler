import hashlib
import shutil
import socket
import struct
import subprocess
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from retrieval import download, select
from test_archive_map import BencodeValue


def encode(value: BencodeValue) -> bytes:
    if isinstance(value, int):
        return b"i" + str(value).encode() + b"e"
    if isinstance(value, bytes):
        return str(len(value)).encode() + b":" + value
    if isinstance(value, list):
        return b"l" + b"".join(map(encode, value)) + b"e"
    return (
        b"d" + b"".join(encode(k) + encode(v) for k, v in sorted(value.items())) + b"e"
    )


class TrackerServer(ThreadingHTTPServer):
    peer_port: int

    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), Tracker)
        self.ready = threading.Event()


class Tracker(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: object) -> None:
        pass

    def do_GET(self):
        server = self.server
        assert isinstance(server, TrackerServer)
        params = parse_qs(urlsplit(self.path).query)
        peers = b""
        if params.get("left") == ["0"]:
            server.peer_port = int(params["port"][0])
            server.ready.set()
        elif server.ready.is_set():
            peers = socket.inet_aton("127.0.0.1") + struct.pack("!H", server.peer_port)
        data = encode({b"interval": 2, b"peers": peers})
        self.send_response(200)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


@unittest.skipUnless(shutil.which("aria2c"), "needs aria2c")
class Retrieval(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.out = root / "out"
        self.tracker = TrackerServer()
        self.addCleanup(self.tracker.server_close)
        self.seed = root / "seed"
        folder = self.seed / "sample"
        folder.mkdir(parents=True)
        self.book = b"An original sample book.\n" * 1400
        files = [b"before" * 5000, self.book, b"after" * 12000]
        for i, data in enumerate(files):
            (folder / str(i + 1)).write_bytes(data)
        allbytes = b"".join(files)
        pieces = b"".join(
            hashlib.sha1(allbytes[i : i + 16384]).digest()
            for i in range(0, len(allbytes), 16384)
        )
        info: dict[bytes, BencodeValue] = {
            b"name": b"sample",
            b"files": [
                {b"length": len(f), b"path": [str(i + 1).encode()]}
                for i, f in enumerate(files)
            ],
            b"piece length": 16384,
            b"pieces": pieces,
            b"private": 1,
        }
        self.path = root / "demo.torrent"
        self.path.write_bytes(
            encode(
                {
                    b"announce": f"http://127.0.0.1:{self.tracker.server_port}/announce".encode(),
                    b"info": info,
                }
            )
        )
        self.hit = dict(
            md5=hashlib.md5(self.book).hexdigest(),
            btih=hashlib.sha1(encode(info)).hexdigest(),
            source_id=2,
            format="txt",
        )

    def test_loopback(self):
        threading.Thread(target=self.tracker.serve_forever, daemon=True).start()
        self.addCleanup(self.tracker.shutdown)
        with subprocess.Popen(
            [
                "aria2c",
                "--no-conf",
                "--disable-ipv6=true",
                "--enable-dht=false",
                "--enable-dht6=false",
                "--enable-peer-exchange=false",
                "--interface=127.0.0.1",
                "--check-integrity=true",
                "--seed-time=1",
                "--dir=" + str(self.seed),
                str(self.path),
            ]
        ) as proc:
            try:
                self.assertTrue(self.tracker.ready.wait(8))
                saved = download(self.path, self.hit, self.out, timeout=22, local=True)
                self.assertEqual(saved.read_bytes(), self.book)
                self.assertEqual(list(self.out.iterdir()), [saved])
                with self.assertRaises(FileExistsError):
                    download(self.path, self.hit, self.out, local=True)
            finally:
                proc.terminate()

    def test_missing_and_space(self):
        with self.assertRaises(ValueError):
            select(self.path, dict(self.hit, source_id=42))
        with patch("retrieval.shutil.disk_usage") as usage:
            usage.return_value.free = 1
            with self.assertRaises(OSError):
                download(self.path, self.hit, self.out, local=True)

    def test_bad_digest(self):
        def wrong(cmd: list[str], *, check: bool, timeout: int) -> None:
            folder = Path(next(s[6:] for s in cmd if s.startswith("--dir=")))
            (folder / "book").write_bytes(b"x" * len(self.book))

        with (
            patch("retrieval.select", return_value=(2, len(self.book))),
            patch("retrieval.subprocess.run", side_effect=wrong),
        ):
            with self.assertRaisesRegex(ValueError, "MD5 mismatch"):
                download(self.path, self.hit, self.out, local=True)
        self.assertEqual(list(self.out.iterdir()), [])
