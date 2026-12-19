import json
import unittest
from unittest.mock import MagicMock, patch

from scry_lookup import lookup


@patch("scry_lookup.scry_sql")
class ScrySearch(unittest.TestCase):
    def test_doi_search(self, sql: MagicMock) -> None:
        doi = "10.1145/359340.359342"
        digest = "c" * 32
        sql.return_value = json.dumps(
            {
                "rows": [
                    [
                        "A method",
                        "Rivest",
                        1978,
                        "en",
                        "pdf",
                        "md5:" + digest,
                        "journal_article",
                        "journals",
                        [doi, "10.1234/noise"],
                        "2026-02-08",
                        1,
                        1,
                        4200,
                        [digest],
                        ["a" * 40],
                        ["b" * 64],
                    ]
                ]
            }
        )
        (hit,) = lookup("https://doi.org/" + doi, "", "", 1)
        query = sql.call_args.args[0]
        self.assertIn("family='journals'", query)
        self.assertIn("has(doi, unhex('" + doi.encode().hex() + "'))", query)
        self.assertEqual(hit["doi"], doi)
        self.assertEqual(hit["url"], "https://doi.org/" + doi)
        self.assertEqual(hit["md5"], digest)
        self.assertTrue(hit["has_paper_fulltext"])
        self.assertTrue(hit["has_file"])
        self.assertEqual(hit["snapshot"], "2026-02-08")
        self.assertEqual(hit["filesize"], 4200)
        self.assertEqual(hit["sha1_candidates"], ["a" * 40])
        self.assertEqual(hit["sha256_candidates"], ["b" * 64])
        self.assertNotIn("md5_candidates", hit)

    def test_category(self, sql: MagicMock) -> None:
        sql.return_value = '{"rows":[]}'
        lookup("", "Science", "", 222, content_type="magazine")
        query = sql.call_args.args[0]
        self.assertIn("content_type='magazine'", query)
        self.assertIn("family='files'", query)
        self.assertIn("LIMIT 100", query)
        self.assertEqual(sql.call_args.kwargs["max_seconds"], 10)

    def test_metadata_only(self, sql: MagicMock) -> None:
        sql.return_value = json.dumps(
            {
                "rows": [
                    [
                        "Something",
                        "",
                        0,
                        "",
                        "",
                        "oclc:20",
                        "book_unknown",
                        "metadata",
                        [],
                        "2026-02-08",
                        0,
                        0,
                        0,
                        ["c" * 32],
                        [],
                        [],
                    ]
                ]
            }
        )
        (hit,) = lookup("something", "", "", 1, family="metadata")
        self.assertEqual(hit["record_id"], "oclc:20")
        self.assertNotIn("md5", hit)
        self.assertNotIn("doi", hit)
        self.assertFalse(hit["has_file"])
        self.assertEqual(hit["md5_candidates"], ["c" * 32])

    def test_no_false_md5(self, sql: MagicMock) -> None:
        sql.return_value = json.dumps(
            {
                "rows": [
                    [
                        "Test",
                        "",
                        2025,
                        "",
                        "",
                        "doi:10.1234/AB",
                        "journal_article",
                        "journals",
                        [],
                        "2026-02-08",
                        0,
                        0,
                        0,
                        ["c" * 32],
                        [],
                        [],
                    ]
                ]
            }
        )
        (hit,) = lookup("test", "", "", 1, family="journals")
        self.assertNotIn("md5", hit)
        self.assertEqual(hit["doi"], "10.1234/ab")

    def test_rejected_filters(self, sql: MagicMock) -> None:
        for kwargs in [{"family": "bogus"}, {"content_type": "bad'"}]:
            with self.assertRaises(ValueError):
                lookup("test", "", "", 1, **kwargs)
        sql.assert_not_called()
