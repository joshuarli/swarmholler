import hashlib
import io
import json
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from zipfile import ZIP_DEFLATED, ZipFile

import scimag_fetch as sf
from test_archive_map import BencodeValue
from test_retrieval import encode


@unittest.skipUnless(shutil.which("aria2c"), "needs aria2c")
class SciMagFetch(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.out = self.root / "out"
        self.paper = b"%PDF-1.4\nAn original synthetic test payload\n%%EOF\n"
        self.hit = {
            "md5": hashlib.md5(self.paper).hexdigest(),
            "name": "sm_00000000-00099999.torrent",
            "zip_name": "libgen.scimag00000000-00000999.zip",
        }
        data = io.BytesIO()
        with ZipFile(data, "w", ZIP_DEFLATED) as z:
            z.writestr("irrelevant.pdf", b"%PDF-other")
            z.writestr("../../escape.pdf", self.paper)
        self.payload = data.getvalue()
        info: dict[bytes, BencodeValue] = {
            b"name": b"00000000",
            b"piece length": 16384,
            b"pieces": hashlib.sha1(b"x" + self.payload).digest(),
            b"files": [
                {b"length": 1, b"path": [b"not-this.zip"]},
                {
                    b"length": len(self.payload),
                    b"path": [self.hit["zip_name"].encode()],
                },
            ],
        }
        (self.root / self.hit["name"]).write_bytes(encode({b"info": info}))
        self.btih = hashlib.sha1(encode(info)).hexdigest()
        (self.root / "torrents.json").write_text(
            json.dumps(
                [
                    dict(
                        display_name=self.hit["name"],
                        group_name="scihub",
                        url="",
                        btih=self.btih,
                    )
                ]
            )
        )
        self.enterContext(patch.object(sf.scimag, "ROOT", self.root))
        self.enterContext(patch.object(sf.scimag, "lookup", return_value=[self.hit]))
        self.transfer = self.enterContext(
            patch.object(sf.retrieval, "transfer", side_effect=self.deliver)
        )

    def deliver(self, path: Path, idx: int, stage: Path, timeout: int) -> Path:
        self.assertEqual(idx, 2)
        archive = stage / "book"
        archive.write_bytes(self.payload)
        return archive

    def test_single_pdf(self):
        saved = sf.download("10.1234/demo", self.out)
        self.assertEqual(saved.read_bytes(), self.paper)
        self.assertEqual(list(self.out.iterdir()), [saved])
        self.assertFalse((self.root / "escape.pdf").exists())
        with self.assertRaises(FileExistsError):
            sf.download("10.1234/demo", self.out)
        self.transfer.assert_called_once()

    def test_bad_md5(self):
        self.hit["md5"] = "f" * 32
        with self.assertRaisesRegex(ValueError, "No PDF"):
            sf.download("10.1234/demo", self.out)
        self.assertEqual(list(self.out.iterdir()), [])

    def test_missing_zip(self):
        self.hit["zip_name"] = "something.zip"
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            sf.download("10.1234/demo", self.out)
        self.transfer.assert_not_called()

    def test_space(self):
        with patch("scimag_fetch.shutil.disk_usage") as usage:
            usage.return_value.free = 1
            with self.assertRaises(OSError):
                sf.download("10.1234/demo", self.out)
            self.transfer.assert_not_called()
