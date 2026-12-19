import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from open_papers import download, normalize

DOI = "10.21105/joss.00024"


class PaperDownload(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)

    def test_normalize(self):
        self.assertEqual(normalize("https://doi.org/" + DOI.upper()), DOI)
        self.assertEqual(normalize("doi: " + DOI), DOI)
        for bad in ("", "../x", "10.21105/../bad", "10.21105/with spaces"):
            with self.assertRaises(ValueError):
                normalize(bad)

    def test_closed(self):
        def fetch(url: str, path: Path, limit: int, deadline: float) -> None:
            path.write_text(
                json.dumps(
                    {
                        "doi": DOI,
                        "locations": [
                            {"is_oa": False, "pdf_url": "https://example.org/a"}
                        ],
                    }
                )
            )

        with patch("open_papers._fetch", side_effect=fetch) as fn:
            with self.assertRaisesRegex(ValueError, "No open PDF"):
                download(DOI, self.folder)
            self.assertEqual(fn.call_count, 1)
        self.assertEqual(list(self.folder.iterdir()), [])

    def test_reject_html_and_fallback(self):
        sample = b"%PDF-1.4\nstartxref\n200\n%%EOF\n"

        def fetch(url: str, path: Path, limit: int, deadline: float) -> None:
            if "api.openalex.org" in url:
                path.write_text(
                    json.dumps(
                        {
                            "doi": DOI,
                            "locations": [
                                {"is_oa": True, "pdf_url": "https://example.org/" + p}
                                for p in ["a", "b"]
                            ],
                        }
                    )
                )
            else:
                path.write_bytes(sample if url.endswith("b") else b"<!doctype html>")

        with (
            patch("open_papers._fetch", side_effect=fetch) as fn,
            patch("open_papers.shutil.which", return_value=None),
        ):
            p = download(DOI, self.folder)
            self.assertEqual(p.read_bytes(), sample)
            with self.assertRaises(FileExistsError):
                download(DOI, self.folder)
            self.assertEqual(fn.call_count, 3)

    def test_mismatch(self):
        def fetch(url: str, path: Path, limit: int, deadline: float) -> None:
            path.write_text(json.dumps({"doi": DOI + "x"}))

        with patch("open_papers._fetch", side_effect=fetch):
            with self.assertRaisesRegex(ValueError, "mismatch"):
                download(DOI, self.folder)
        self.assertEqual(list(self.folder.iterdir()), [])
