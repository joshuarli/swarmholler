import json
import subprocess
import unittest
import urllib.request as http
from pathlib import Path


@unittest.skipUnless(
    Path("swarmholler.db").exists(), "Build the book catalog for integration tests"
)
class Catalog(unittest.TestCase):
    def query(self, *args: str) -> list[dict[str, object]]:
        value: object = json.loads(
            subprocess.check_output(
                ["./swarmholler", "--json", "--catalog", "books", *args]
            )
        )
        assert isinstance(value, list)
        hits: list[dict[str, object]] = []
        for row in value:
            assert isinstance(row, dict)
            hit: dict[str, object] = {}
            for key, field in row.items():
                assert isinstance(key, str)
                hit[key] = field
            hits.append(hit)
        return hits

    def test_fields_and_hash(self):
        hits = self.query("-a", "Le Guin", "-t", "darkness")
        self.assertTrue(hits)
        for r in hits:
            author, title = r["author"], r["title"]
            assert isinstance(author, str) and isinstance(title, str)
            self.assertIn("guin", author.lower())
            self.assertIn("darkness", title.lower())
        item = next(x for x in hits if x["md5"])
        digest = item["md5"]
        assert isinstance(digest, str)
        self.assertIn(item, self.query(digest.upper()))

    def test_prefix(self):
        self.assertTrue(self.query("-t", "cryptograph*"))
        self.assertEqual(self.query("--", "---"), [])

    def test_gutenberg(self):
        self.assertTrue(
            any(
                r["source_id"] == -1342
                for r in self.query("-a", "Austen", "-t", "pride prejudice")
            )
        )

    def test_browser_api(self):
        with subprocess.Popen(
            ["./swarmholler", "--serve", "--port", "0"],
            stdout=subprocess.PIPE,
            text=True,
        ) as p:
            try:
                assert p.stdout is not None
                base = p.stdout.readline().strip()

                def page(n: int) -> list[object]:
                    with http.urlopen(base + "search?q=algebra&offset=" + str(n)) as r:
                        result: object = json.load(r)
                    assert isinstance(result, list)
                    rows: list[object] = []
                    for row in result:
                        rows.append(row)
                    return rows

                self.assertEqual(len(page(0)), 41)
                self.assertEqual(page(0)[40], page(40)[0])
                with http.urlopen(base) as r:
                    self.assertIn("Swarmholler", r.read().decode())
            finally:
                p.terminate()


if __name__ == "__main__":
    unittest.main()
