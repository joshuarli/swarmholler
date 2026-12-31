import unittest

from benchmarks import measure_metadata_density as density


class DensityHelpers(unittest.TestCase):
    def test_front_code_round_trip(self) -> None:
        values = [b"isbn10:0030135583", b"isbn10:0064301540", b"isbn13:9780030135589",
                  b"oclc:1234", b"oclc:1235", b"oclc:99999999"]
        encoded, common = density.front_code(values)
        self.assertEqual(density.front_decode(encoded), sorted(values))
        self.assertGreater(common, 0)
        self.assertLess(len(encoded), sum(map(len, values)))

    def test_varint_length(self) -> None:
        for value in (0, 1, 127, 128, 16383, 16384, 10**9):
            encoded = density.varint_bytes(value)
            self.assertEqual(len(encoded), density.varint_length(value))

    def test_posting_floors_are_positive_and_bounded(self) -> None:
        self.assertGreater(density.comb_bits(10, 10000), 0)
        self.assertGreater(density.elias_fano_bits(10, 10000), 0)
        self.assertGreater(density.best_rice_bits([100, 200, 300]), 0)
        self.assertGreater(density.best_rice_bits([1, 1, 1]), 0)
        self.assertEqual(density.comb_bits(0, 10000), 0)

    def test_checksum_validators(self) -> None:
        self.assertTrue(density.isbn10_valid("0030135583"))
        self.assertFalse(density.isbn10_valid("0030135584"))
        self.assertTrue(density.isbn13_valid("9780030135583"))
        self.assertFalse(density.isbn13_valid("9780030135589"))
        self.assertTrue(density.issn_valid("03178471"))
        self.assertFalse(density.issn_valid("03178472"))

    def test_column_encoding_distinguishes_types(self) -> None:
        missing = density.encode_column_value(None)
        empty_list = density.encode_column_value([])
        empty_text = density.encode_column_value("")
        self.assertNotEqual(missing, empty_list)
        self.assertNotEqual(empty_list, empty_text)
        self.assertNotEqual(density.canonical_column_value("title_best", "1"),
                            density.canonical_column_value("title_best", 1))


if __name__ == "__main__":
    unittest.main()
