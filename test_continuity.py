import json
import unittest

import continuity


def source_record(identifier: str, value: str, *,
                  display: dict[str, object] | None = None,
                  search: dict[str, object] | None = None,
                  identifiers: dict[str, object] | None = None) -> continuity.SourceRecord:
    merged = dict(identifiers or {})
    merged.setdefault(identifier, [value])
    return continuity.SourceRecord(
        continuity.SourceRef(source="openlibrary", snapshot="2026-12-01",
                             record_id=f"ol:{value}"),
        continuity.Record(dict(display or {}), dict(search or {}), merged),
    )


def base_record(identifier: str, value: str, *,
                display: dict[str, object] | None = None,
                search: dict[str, object] | None = None,
                identifiers: dict[str, object] | None = None) -> continuity.BaseRecord:
    merged = dict(identifiers or {})
    merged.setdefault(identifier, [value])
    return continuity.BaseRecord(
        f"core:2026-02-08:aarecords_metadata:0:{value}",
        continuity.Record(dict(display or {}), dict(search or {}), merged),
    )


class ContinuityTest(unittest.TestCase):
    def test_new_record_preserves_full_payload_and_claims(self) -> None:
        source = source_record(
            "isbn13", "978-0-262-03384-8",
            display={"title_best": "Introduction to Algorithms",
                     "publisher_best": None, "edition_varia_best": ""},
            search={"search_title": "Introduction to Algorithms"},
        )
        result = continuity.reconcile(source, [])
        self.assertEqual(result.source, source.ref)
        self.assertEqual(result.kind, continuity.Kind.NEW)
        self.assertIsNotNone(result.patch)
        assert result.patch is not None
        self.assertEqual(result.patch.display,
                         {"title_best": "Introduction to Algorithms",
                          "edition_varia_best": ""})
        self.assertEqual(result.patch.identifiers, {"isbn13": ("978-0-262-03384-8",)})

    def test_duplicate_matches_canonical_identifiers_without_payload(self) -> None:
        base = base_record(
            "isbn13", "9780262033848",
            display={"title_best": "Introduction to Algorithms", "year_best": "2009"},
        )
        source = source_record(
            "isbn13", "978-0-262-03384-8",
            display={"title_best": "Introduction to Algorithms", "year_best": "2009"},
        )
        result = continuity.reconcile(source, [base])
        self.assertEqual(result.source, source.ref)
        self.assertEqual(result.kind, continuity.Kind.DUPLICATE)
        self.assertIsNone(result.patch)
        self.assertEqual(result.base, base)

    def test_enrichment_adds_missing_fields_and_identifiers(self) -> None:
        base = base_record(
            "doi", "10.1000/ABC",
            display={"title_best": "A paper"},
            identifiers={"doi": ["10.1000/abc"]},
        )
        source = source_record(
            "doi", "https://doi.org/10.1000/abc",
            display={"title_best": "A paper", "publisher_best": "Journal"},
            search={"search_publisher": "Journal"},
            identifiers={"openalex": ["W123"]},
        )
        result = continuity.reconcile(source, [base])
        self.assertEqual(result.kind, continuity.Kind.ENRICHMENT)
        assert result.patch is not None
        self.assertEqual(result.patch.display, {"publisher_best": "Journal"})
        self.assertEqual(result.patch.search, {"search_publisher": "Journal"})
        self.assertEqual(result.patch.identifiers, {"openalex": ("W123",)})
        roundtrip = continuity.Record({}, {}, result.patch.identifiers)
        self.assertEqual(continuity.match_keys(roundtrip),
                         frozenset({("openalex", "W123")}))

    def test_strong_identifier_conflict_is_a_provenance_preserving_correction(self) -> None:
        base = base_record(
            "doi", "10.1000/example",
            display={"title_best": "Old title", "year_best": "2020"},
        )
        source = source_record(
            "doi", "10.1000/EXAMPLE",
            display={"title_best": "Corrected title", "year_best": "2021"},
        )
        result = continuity.reconcile(source, [base])
        self.assertEqual(result.source, source.ref)
        self.assertEqual(result.kind, continuity.Kind.CORRECTION)
        self.assertEqual(result.base, base)
        assert result.patch is not None
        self.assertEqual(result.patch.display,
                         {"title_best": "Corrected title", "year_best": "2021"})
        self.assertEqual({item.field for item in result.conflicts},
                         {"display.title_best", "display.year_best"})

    def test_weak_identifier_with_conflicting_identity_is_ambiguous(self) -> None:
        base = base_record(
            "oclc", "12345",
            display={"title_best": "Alpha", "author_best": "Smith", "year_best": "1999"},
        )
        source = source_record(
            "oclc", "12345",
            display={"title_best": "Beta", "author_best": "Jones", "year_best": "2005"},
        )
        result = continuity.reconcile(source, [base])
        self.assertEqual(result.kind, continuity.Kind.AMBIGUOUS)
        self.assertIsNone(result.patch)
        self.assertEqual(result.candidates, (base.ref,))
        self.assertEqual(len(result.conflicts), 3)

    def test_weak_identifier_without_identity_evidence_is_ambiguous(self) -> None:
        base = base_record("oclc", "12345", display={"publisher_best": "A"})
        source = source_record("oclc", "12345", display={"publisher_best": "B"})
        result = continuity.reconcile(source, [base])
        self.assertEqual(result.kind, continuity.Kind.AMBIGUOUS)
        self.assertIsNone(result.patch)
        self.assertEqual(result.candidates, (base.ref,))

    def test_weak_identifier_with_corroborating_identity_allows_correction(self) -> None:
        base = base_record(
            "oclc", "12345",
            display={"title_best": "Alpha", "author_best": "Smith", "year_best": "1999"},
        )
        source = source_record(
            "oclc", "12345",
            display={"title_best": "Alpha revised", "author_best": "Smith", "year_best": "1999"},
        )
        result = continuity.reconcile(source, [base])
        self.assertEqual(result.kind, continuity.Kind.CORRECTION)
        self.assertEqual([item.field for item in result.conflicts], ["display.title_best"])

    def test_multiple_candidates_are_ambiguous(self) -> None:
        first = base_record("oclc", "12345", display={"title_best": "Alpha"})
        second = base_record("oclc", "12345", display={"title_best": "Beta"})
        second = continuity.BaseRecord("core:2026-02-08:aarecords_metadata:1:1", second.record)
        source = source_record("oclc", "12345", display={"title_best": "Alpha"})
        result = continuity.reconcile(source, [second, first])
        self.assertEqual(result.kind, continuity.Kind.AMBIGUOUS)
        self.assertEqual(result.candidates, tuple(sorted((first.ref, second.ref))))

    def test_empty_values_remain_distinct_from_missing_fields(self) -> None:
        base = base_record(
            "doi", "10.1000/empty",
            display={"title_best": "Title", "publisher_best": ""},
        )
        source = source_record(
            "doi", "10.1000/empty",
            display={"title_best": "Title", "publisher_best": "Publisher",
                     "edition_varia_best": ""},
        )
        result = continuity.reconcile(source, [base])
        self.assertEqual(result.kind, continuity.Kind.CORRECTION)
        assert result.patch is not None
        self.assertEqual(result.patch.display,
                         {"publisher_best": "Publisher", "edition_varia_best": ""})
        self.assertEqual([item.field for item in result.conflicts], ["display.publisher_best"])
        null_source = source_record(
            "doi", "10.1000/empty",
            display={"title_best": "Title", "publisher_best": None},
        )
        self.assertEqual(continuity.reconcile(null_source, [base]).kind,
                         continuity.Kind.DUPLICATE)

    def test_all_strong_identifier_schemes_allow_correction(self) -> None:
        for scheme in sorted(continuity.STRONG_IDENTIFIERS):
            with self.subTest(scheme=scheme):
                value = "10.1000/strong" if scheme == "doi" else "12345"
                base = base_record(
                    scheme, value,
                    display={"title_best": "Old", "author_best": "A", "year_best": "2000"},
                )
                source = source_record(
                    scheme, value,
                    display={"title_best": "New", "author_best": "B", "year_best": "2001"},
                )
                result = continuity.reconcile(source, [base])
                self.assertEqual(result.kind, continuity.Kind.CORRECTION)

    def test_invalid_identifier_and_non_text_identity_are_rejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "Invalid DOI"):
            continuity.canonical_claim("doi", "https://doi.org/")
        with self.assertRaisesRegex(ValueError, "empty"):
            continuity.canonical_claim("isbn13", "-")
        base = base_record("oclc", "123", display={"title_best": "Old", "year_best": 2000})
        source = source_record("oclc", "123", display={"title_best": "New"})
        with self.assertRaisesRegex(TypeError, "text identity"):
            continuity.reconcile(source, [base])

    def test_reconciliation_rejects_impossible_states(self) -> None:
        source = source_record("doi", "10.1000/state")
        base = base_record("doi", "10.1000/state")
        empty = continuity.Patch({}, {}, {})
        with self.assertRaisesRegex(ValueError, "Invalid duplicate"):
            continuity.Reconciliation(
                source.ref, continuity.Kind.DUPLICATE, (base.ref,),
                patch=empty, base=base,
            )
        with self.assertRaisesRegex(ValueError, "Invalid new"):
            continuity.Reconciliation(source.ref, continuity.Kind.NEW, (), patch=empty)
        conflict = continuity.Conflict("display.title_best", "Old", "New")
        with self.assertRaisesRegex(ValueError, "Invalid correction"):
            continuity.Reconciliation(
                source.ref, continuity.Kind.CORRECTION, (base.ref,),
                patch=empty, conflicts=(conflict,), base=base,
            )
        with self.assertRaisesRegex(ValueError, "Invalid reconciliation kind"):
            continuity.Reconciliation(
                source.ref, json.loads('"duplicate"'), (base.ref,),
                patch=empty, conflicts=(conflict,), base=base,
            )
        with self.assertRaisesRegex(TypeError, "identifiers must be a mapping"):
            continuity.Record({}, {}, json.loads("null"))

    def test_source_ref_validation(self) -> None:
        with self.assertRaisesRegex(ValueError, "record_id"):
            continuity.SourceRef(source="openalex", snapshot="2026-12-01", record_id=" ")
        with self.assertRaisesRegex(ValueError, "base record"):
            continuity.BaseRecord(" ", continuity.Record({}, {}, {}))


if __name__ == "__main__":
    unittest.main()
