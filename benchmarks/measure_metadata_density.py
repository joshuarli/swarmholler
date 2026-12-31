"""Measure storage components and structural floors for aarecords_metadata samples."""

from array import array
import argparse
from collections import Counter, defaultdict
from collections.abc import Generator
from compression import zstd
from contextlib import closing, contextmanager
import hashlib
import json
import lzma
import math
import os
from pathlib import Path
import signal
import sqlite3
import sys
import tempfile
from typing import Any, cast

import metadata_compact as compact
import metadata_core as core
from catalog_types import json_object, text_field
from metadata import FIELDS, LOOKUP, strings, snapshot

FAMILY = "aarecords_metadata"
SHARDS = range(12)
REPO = Path(__file__).resolve().parent.parent
ZSTD_LEVEL = 9
FULL_CORPUS_ROWS = sum(p["rows"] for p in snapshot()["partitions"] if p["collection"] == FAMILY)


def varint_bytes(value: int) -> bytes:
    if value < 0:
        raise ValueError("Negative varint")
    out = bytearray()
    while value >= 128:
        out.append((value & 127) | 128)
        value >>= 7
    out.append(value)
    return bytes(out)


def varint_length(value: int) -> int:
    if value < 0:
        raise ValueError("Negative varint")
    length = 1
    while value >= 128:
        length += 1
        value >>= 7
    return length


def write_varint(target: bytearray, value: int) -> None:
    if value < 0:
        raise ValueError("Negative varint")
    while value >= 128:
        target.append((value & 127) | 128)
        value >>= 7
    target.append(value)


def front_code(items: list[bytes]) -> tuple[bytes, int]:
    out = bytearray()
    previous = b""
    common_total = 0
    for item in sorted(items):
        common = 0
        for left, right in zip(previous, item, strict=False):
            if left != right:
                break
            common += 1
        common_total += common
        write_varint(out, common)
        write_varint(out, len(item) - common)
        out.extend(item[common:])
        previous = item
    return bytes(out), common_total


def front_decode(data: bytes) -> list[bytes]:
    items: list[bytes] = []
    previous = b""
    position = 0
    while position < len(data):
        common = shift = 0
        while True:
            byte = data[position]
            position += 1
            common |= (byte & 127) << shift
            if byte < 128:
                break
            shift += 7
        length = shift = 0
        while True:
            byte = data[position]
            position += 1
            length |= (byte & 127) << shift
            if byte < 128:
                break
            shift += 7
        suffix = data[position:position + length]
        position += length
        item = previous[:common] + suffix
        items.append(item)
        previous = item
    return items


def zstd_size(data: bytes, level: int = ZSTD_LEVEL) -> int:
    if not data:
        return 0
    return len(zstd.compress(data, options={zstd.CompressionParameter.compression_level: level}))


def lzma_size(data: bytes) -> int:
    if not data:
        return 0
    return len(lzma.compress(data, preset=6))


def entropy_bits(counts: Counter[Any]) -> float:
    total = sum(counts.values())
    if not total:
        return 0.0
    return sum(count * math.log2(total / count) for count in counts.values())


def comb_bits(n: int, universe: int) -> float:
    if n <= 0:
        return 0.0
    if n > universe:
        raise ValueError("Posting list exceeds universe")
    return (math.lgamma(universe + 1) - math.lgamma(n + 1)
            - math.lgamma(universe - n + 1)) / math.log(2)


def elias_fano_bits(n: int, universe: int) -> float:
    if n <= 0 or n >= universe:
        return 0.0
    low = max(0, int(math.floor(math.log2(universe / n))))
    return n * (low + 2) + (universe >> low)


def best_rice_bits(gaps: list[int]) -> int:
    if not gaps:
        return 0
    best: int | None = None
    for parameter in range(0, 40):
        bits = sum(((gap - 1) >> parameter) + 1 + parameter for gap in gaps) + 6
        if best is None or bits < best:
            best = bits
    if best is None:
        raise AssertionError("Missing Rice result")
    return best


def isbn10_valid(value: str) -> bool:
    if len(value) != 10 or not value[:9].isdigit() or value[9] not in "0123456789Xx":
        return False
    total = sum((10 - index) * int(digit) for index, digit in enumerate(value[:9]))
    total += 10 if value[9] in "Xx" else int(value[9])
    return total % 11 == 0


def isbn13_valid(value: str) -> bool:
    if len(value) != 13 or not value.isdigit():
        return False
    total = sum((1 if index % 2 == 0 else 3) * int(digit)
                for index, digit in enumerate(value[:12]))
    return (10 - total % 10) % 10 == int(value[12])


def issn_valid(value: str) -> bool:
    if len(value) != 8 or not value[:7].isdigit() or value[7] not in "0123456789Xx":
        return False
    total = sum((8 - index) * int(digit) for index, digit in enumerate(value[:7]))
    total += 10 if value[7] in "Xx" else int(value[7])
    return total % 11 == 0


def rounded(value: float, digits: int = 6) -> float:
    return round(value, digits)


def paths_and_prefixes(args: argparse.Namespace) -> tuple[list[Path], list[core.Prefix]]:
    pins = json_object((REPO / "benchmarks" / "strata_source.json").read_bytes())
    references: list[Path] = []
    prefixes: list[core.Prefix] = []
    for shard in SHARDS:
        if shard == 0:
            prefix = core.pinned(FAMILY)
            reference = args.shard0_reference
        else:
            prefix = core.Prefix(FAMILY, shard, text_field(pins, f"{FAMILY}__{shard}"))
            reference = args.strata_root / f"{prefix.key}.db"
        if not reference.is_file():
            raise FileNotFoundError(f"Missing pinned reference sample: {reference}")
        references.append(reference)
        prefixes.append(prefix)
    return references, prefixes


def validate_v3_sample(path: Path, prefix: core.Prefix) -> None:
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        compact.header(db, prefix)
        version = db.execute("PRAGMA user_version").fetchone()
        if version != (3,):
            raise ValueError(f"Expected compact v3 sample: {path}")


def ensure_v3_samples(references: list[Path], prefixes: list[core.Prefix],
                      scratch: Path) -> list[Path]:
    scratch = scratch.resolve()
    scratch.mkdir(parents=True, exist_ok=True)
    destinations: list[Path] = []
    for reference, prefix in zip(references, prefixes, strict=True):
        destination = scratch / f"{prefix.key}.db"
        if destination.is_file():
            try:
                validate_v3_sample(destination, prefix)
            except (sqlite3.DatabaseError, ValueError, zstd.ZstdError):
                destination.unlink()
        if not destination.exists():
            with closing(sqlite3.connect(reference.as_uri() + "?mode=ro", uri=True)) as source:
                core.receipt(source, prefix)
                with tempfile.TemporaryDirectory(dir=scratch) as folder:
                    candidate = Path(folder) / "sample.db"
                    with closing(sqlite3.connect(candidate)) as db:
                        compact.build(source, db, prefix)
                        db.commit()
                    validate_v3_sample(candidate, prefix)
                    os.replace(candidate, destination)
        destinations.append(destination)
    return destinations


def add_string_field(field: str, value: str, shard: int, field_stats: dict[str, Any],
                     shard_masks: dict[str, dict[str, int]]) -> None:
    stats = field_stats[field]
    stats["occurrences"] += 1
    stats["bytes"] += len(value.encode())
    stats["counts"][value] += 1
    shard_masks[field][value] = shard_masks[field].get(value, 0) | (1 << shard)
    if len(value.encode()) == 0:
        stats["empty_occurrences"] += 1


def add_field_value(field: str, value: object, shard: int, field_stats: dict[str, Any],
                    shard_masks: dict[str, dict[str, int]]) -> None:
    stats = field_stats[field]
    stats["rows_present"] += 1
    if isinstance(value, str):
        add_string_field(field, value, shard, field_stats, shard_masks)
    elif isinstance(value, list):
        stats["list_rows"] += 1
        strings_seen: list[str] = []
        for item in value:
            if not isinstance(item, str):
                raise TypeError("Expected text list item")
            strings_seen.append(item)
            add_string_field(field, item, shard, field_stats, shard_masks)
        if len(strings_seen) != len(set(strings_seen)):
            stats["rows_with_repeated_items"] += 1
    elif value is None:
        stats["null_rows"] += 1
    else:
        stats["other_rows"] += 1


def token_stats(texts: list[tuple[str, str]]) -> tuple[int, int, int, Counter[str]]:
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("CREATE VIRTUAL TABLE t USING fts5(title,author,"
                   "tokenize='unicode61 remove_diacritics 2',detail=column,columnsize=0)")
        db.executemany("INSERT INTO t(rowid,title,author) VALUES(?,?,?)",
                       ((index + 1, title, author) for index, (title, author) in enumerate(texts)))
        db.execute("CREATE VIRTUAL TABLE v USING fts5vocab(t,instance)")
        title_tokens = 0
        author_tokens = 0
        counts: Counter[str] = Counter()
        for term, column, _offset in db.execute("SELECT term,col,offset FROM v"):
            if column == "title":
                title_tokens += 1
            else:
                author_tokens += 1
            counts[term] += 1
        return title_tokens, author_tokens, len(counts), counts


def measure_reference(references: list[Path], prefixes: list[core.Prefix]) -> dict[str, Any]:
    field_stats: dict[str, dict[str, Any]] = {}
    shard_masks: dict[str, dict[str, int]] = {}

    def ensure_field(name: str) -> dict[str, Any]:
        if name not in field_stats:
            field_stats[name] = {"rows_present": 0, "occurrences": 0, "bytes": 0,
                                 "empty_occurrences": 0, "list_rows": 0, "null_rows": 0,
                                 "other_rows": 0, "rows_with_repeated_items": 0,
                                 "counts": Counter()}
            shard_masks[name] = {}
        return field_stats[name]

    for name in ("rid",):
        ensure_field(name)
    for field in sorted(compact.DISPLAY_KEYS):
        ensure_field("d:" + field)
    for field in sorted(LOOKUP):
        ensure_field("s:" + field)
    for scheme in ("aarecord_id", "oclc", "isbn10", "isbn13", "issn", "doi", "isbn_invalid"):
        ensure_field("id:" + scheme)

    row_count = 0
    shard_rows: list[int] = []
    raw_json_bytes = 0
    factored_json_bytes = 0
    factored_eligible = 0
    fallback_reasons: Counter[str] = Counter()
    stored_string_bytes = 0
    raw_claim_pairs = 0
    unique_claim_pairs = 0
    duplicate_claim_pairs = 0
    duplicate_claim_value_bytes = 0
    aarecord_eq_rid = 0
    alias_eq_rid = 0
    rid_schemes: Counter[str] = Counter()
    rid_lengths: Counter[int] = Counter()
    rid_numeric = 0
    id_values_per_row: Counter[int] = Counter()
    values_per_scheme: Counter[str] = Counter()
    scheme_rows: Counter[str] = Counter()
    scheme_lengths: dict[str, Counter[int]] = defaultdict(Counter)
    scheme_checksum: dict[str, Counter[str]] = defaultdict(Counter)
    scheme_unique: dict[str, set[str]] = defaultdict(set)
    scheme_bytes: Counter[str] = Counter()
    scheme_occurrences: Counter[str] = Counter()
    search_pairs: dict[str, Counter[str]] = defaultdict(Counter)
    search_bytes: Counter[str] = Counter()
    search_comparisons: Counter[str] = Counter()
    fallback_usage: Counter[str] = Counter()
    tuple_hashes = {"row": set(), "display": set(), "search": set(), "identifiers": set()}
    duplicate_rows = 0
    cross_shard_duplicate_rows = 0
    row_digest_shard: dict[bytes, int] = {}
    display_duplicate_rows = 0
    search_duplicate_rows = 0
    ids_duplicate_rows = 0
    per_shard_unique_sum: Counter[str] = Counter()
    per_shard_unique_counts: dict[str, list[int]] = defaultdict(list)
    token_title = 0
    token_author = 0
    token_unique_sum = 0
    token_counts: Counter[str] = Counter()
    raw_title_author_bytes = 0
    text_pairs_by_shard: list[tuple[str, str]] = []

    for shard, (reference, prefix) in enumerate(zip(references, prefixes, strict=True)):
        local_unique: dict[str, set[str]] = defaultdict(set)
        with closing(sqlite3.connect(reference.as_uri() + "?mode=ro", uri=True)) as db:
            core.receipt(db, prefix)
            rows = list(compact._reference_rows(db, prefix))
        shard_rows.append(len(rows))
        text_pairs_by_shard = []
        for row in rows:
            row_count += 1
            rid = row.record_id
            raw_record = json.dumps((rid, row.display, row.search, row.identifiers),
                                    ensure_ascii=False, separators=(",", ":")).encode()
            factored_record = compact.factor_core(row)
            raw_json_bytes += len(raw_record)
            factored_json_bytes += len(factored_record)
            reasons: list[str] = []
            if list(row.display) != list(compact.DISPLAY_KEYS):
                reasons.append("display_keys")
            if row.search.keys() != compact.LOOKUP:
                reasons.append("search_keys")
            if row.identifiers.get("aarecord_id") != [rid]:
                reasons.append("aarecord_id")
            for field in FIELDS:
                if (not isinstance(row.display.get(field + "_best"), str)
                        or row.display.get(field + "_best")
                        != row.search.get("search_" + field)):
                    reasons.append("best_vs_search_" + field)
                    break
            if reasons:
                fallback_reasons[",".join(reasons)] += 1
            else:
                factored_eligible += 1
            add_field_value("rid", rid, shard, field_stats, shard_masks)
            local_unique["rid"].add(rid)
            scheme, sep, suffix = rid.partition(":")
            rid_schemes[scheme if sep else ""] += 1
            rid_lengths[len(rid)] += 1
            if sep and suffix.isdigit():
                rid_numeric += 1
            if row.identifiers.get("aarecord_id") == [rid]:
                aarecord_eq_rid += 1
            if sep and row.identifiers.get(scheme) == [suffix]:
                alias_eq_rid += 1
            raw_keys = list(row.keys())
            unique_keys = set(raw_keys)
            raw_claim_pairs += len(raw_keys)
            unique_claim_pairs += len(unique_keys)
            extra_pairs = Counter(raw_keys)
            for pair, count in extra_pairs.items():
                if count > 1:
                    duplicate_claim_pairs += count - 1
                    duplicate_claim_value_bytes += len(pair[1].encode()) * (count - 1)

            for field, value in row.display.items():
                name = "d:" + field
                ensure_field(name)
                add_field_value(name, value, shard, field_stats, shard_masks)
                if isinstance(value, str):
                    local_unique[name].add(value)
                elif isinstance(value, list):
                    for item in value:
                        if isinstance(item, str):
                            local_unique[name].add(item)
            for field, value in row.search.items():
                name = "s:" + field
                ensure_field(name)
                add_field_value(name, value, shard, field_stats, shard_masks)
                if isinstance(value, str):
                    local_unique[name].add(value)
                elif isinstance(value, list):
                    for item in value:
                        if isinstance(item, str):
                            local_unique[name].add(item)
            row_ids_values = 0
            for scheme_name, value in sorted(row.identifiers.items()):
                name = "id:" + scheme_name
                ensure_field(name)
                scheme_rows[scheme_name] += 1
                add_field_value(name, value, shard, field_stats, shard_masks)
                for item in strings(value):
                    row_ids_values += 1
                    scheme_occurrences[scheme_name] += 1
                    scheme_bytes[scheme_name] += len(item.encode())
                    scheme_lengths[scheme_name][len(item)] += 1
                    scheme_unique[scheme_name].add(item)
                    local_unique[name].add(item)
                    if scheme_name == "isbn10":
                        scheme_checksum[scheme_name]["valid" if isbn10_valid(item) else "invalid"] += 1
                    elif scheme_name == "isbn13":
                        scheme_checksum[scheme_name]["valid" if isbn13_valid(item) else "invalid"] += 1
                    elif scheme_name == "issn":
                        scheme_checksum[scheme_name]["valid" if issn_valid(item) else "invalid"] += 1
            id_values_per_row[row_ids_values] += 1
            for key in unique_keys:
                if key[0].startswith("claim:"):
                    values_per_scheme[key[0].removeprefix("claim:")] += 1

            for field in FIELDS:
                best = row.display.get(field + "_best")
                search = row.search.get("search_" + field)
                best_text = best if isinstance(best, str) else ""
                search_text = search if isinstance(search, str) else ""
                if best_text:
                    fallback_usage[field + ":best_present"] += 1
                    if search_text != best_text:
                        search_pairs[field]["different"] += 1
                        search_bytes[field] += len(search_text.encode())
                    else:
                        search_pairs[field]["equal"] += 1
                else:
                    fallback_usage[field + ":best_empty"] += 1
                    if search_text:
                        fallback_usage[field + ":fallback_used"] += 1
                        search_pairs[field]["fallback"] += 1
                    else:
                        search_pairs[field]["both_empty"] += 1
            for key in ("search_doi", "search_isbn13", "search_most_likely_language_code"):
                value = row.search.get(key)
                value_bytes = sum(len(item.encode()) for item in strings(value))
                search_bytes[key] += value_bytes
            doi_ids = list(strings(row.identifiers.get("doi")))
            doi_search = list(strings(row.search.get("search_doi")))
            if doi_search == doi_ids:
                search_comparisons["search_doi==identifiers.doi"] += 1
            elif not doi_search:
                search_comparisons["search_doi:empty_but_ids"] += 1
            else:
                search_comparisons["search_doi:differ"] += 1
            if ([item.strip().lower() for item in doi_search]
                    == [item.strip().lower() for item in doi_ids]):
                search_comparisons["search_doi_norm==ids_norm"] += 1
            isbn_ids = list(strings(row.identifiers.get("isbn13")))
            isbn_search = list(strings(row.search.get("search_isbn13")))
            if isbn_search == isbn_ids:
                search_comparisons["search_isbn13==identifiers.isbn13"] += 1
            elif not isbn_search:
                search_comparisons["search_isbn13:empty_but_ids"] += 1
            else:
                search_comparisons["search_isbn13:differ"] += 1
            language_display = row.display.get("most_likely_language_codes")
            language_search = row.search.get("search_most_likely_language_code")
            if language_search == language_display:
                search_comparisons["search_language==display.most_likely"] += 1
            elif not language_search:
                search_comparisons["search_language:empty"] += 1
            else:
                search_comparisons["search_language:differ"] += 1
            if row.display.get("language_codes") == language_display:
                search_comparisons["language_codes==most_likely_language_codes"] += 1

            stored_string_bytes += len(rid.encode())
            if not reasons:
                for key in compact.DISPLAY_KEYS:
                    value = row.display.get(key)
                    if isinstance(value, str):
                        stored_string_bytes += len(value.encode())
                    elif isinstance(value, list):
                        stored_string_bytes += sum(len(item.encode()) for item in value
                                                   if isinstance(item, str))
                for key in compact.SEARCH_KEYS:
                    value = row.search.get(key)
                    if isinstance(value, str):
                        stored_string_bytes += len(value.encode())
                    elif isinstance(value, list):
                        stored_string_bytes += sum(len(item.encode()) for item in value
                                                   if isinstance(item, str))
                residual_ids = dict(row.identifiers)
                if residual_ids.get("aarecord_id") == [rid]:
                    del residual_ids["aarecord_id"]
                if sep and residual_ids.get(scheme) == [suffix]:
                    del residual_ids[scheme]
                for value in residual_ids.values():
                    stored_string_bytes += sum(len(item.encode()) for item in strings(value))
            else:
                for value in list(row.display.values()) + list(row.search.values()) + list(row.identifiers.values()):
                    for item in strings(value):
                        stored_string_bytes += len(item.encode())
            display_encoded = json.dumps(row.display, sort_keys=True, ensure_ascii=False,
                                         separators=(",", ":")).encode()
            search_encoded = json.dumps(row.search, sort_keys=True, ensure_ascii=False,
                                        separators=(",", ":")).encode()
            ids_encoded = json.dumps(row.identifiers, sort_keys=True, ensure_ascii=False,
                                     separators=(",", ":")).encode()
            row_digest = hashlib.blake2b(display_encoded + search_encoded + ids_encoded
                                         + rid.encode(), digest_size=16).digest()
            display_digest = hashlib.blake2b(display_encoded, digest_size=16).digest()
            search_digest = hashlib.blake2b(search_encoded, digest_size=16).digest()
            ids_digest = hashlib.blake2b(ids_encoded, digest_size=16).digest()
            if row_digest in tuple_hashes["row"]:
                duplicate_rows += 1
                if row_digest_shard.get(row_digest) != shard:
                    cross_shard_duplicate_rows += 1
            else:
                tuple_hashes["row"].add(row_digest)
                row_digest_shard[row_digest] = shard
            if display_digest in tuple_hashes["display"]:
                display_duplicate_rows += 1
            else:
                tuple_hashes["display"].add(display_digest)
            if search_digest in tuple_hashes["search"]:
                search_duplicate_rows += 1
            else:
                tuple_hashes["search"].add(search_digest)
            if ids_digest in tuple_hashes["identifiers"]:
                ids_duplicate_rows += 1
            else:
                tuple_hashes["identifiers"].add(ids_digest)
            title = row.preferred("title")
            author = row.preferred("author")
            text_pairs_by_shard.append((title, author))
            raw_title_author_bytes += len(title.encode()) + len(author.encode())
        for field, values in local_unique.items():
            per_shard_unique_sum[field] += len(values)
            per_shard_unique_counts[field].append(len(values))
        title_tokens, author_tokens, unique_tokens, shard_token_counts = token_stats(text_pairs_by_shard)
        token_title += title_tokens
        token_author += author_tokens
        token_unique_sum += unique_tokens
        token_counts.update(shard_token_counts)

    fields_report: dict[str, Any] = {}
    for name in sorted(field_stats):
        stats = field_stats[name]
        counts = cast(Counter[str], stats["counts"])
        occurrences = stats["occurrences"]
        unique = len(counts)
        total_bytes = stats["bytes"]
        unique_bytes = sum(len(value.encode()) for value in counts)
        masks = shard_masks[name]
        shared_strings = sum(1 for value in counts if masks[value].bit_count() > 1)
        shared_bytes = sum(len(value.encode()) for value in counts
                           if masks[value].bit_count() > 1)
        fields_report[name] = {
            "rows_present": stats["rows_present"],
            "occurrences": occurrences,
            "unique_strings": unique,
            "total_string_bytes": total_bytes,
            "unique_string_bytes": unique_bytes,
            "bytes_per_row": rounded(total_bytes / row_count),
            "duplication_factor": rounded(occurrences / unique) if unique else 0.0,
            "rows_with_repeated_items": stats["rows_with_repeated_items"],
            "list_rows": stats["list_rows"],
            "null_rows": stats["null_rows"],
            "empty_occurrences": stats["empty_occurrences"],
            "unique_strings_sum_over_shards": per_shard_unique_sum[name],
            "strings_seen_in_multiple_shards": shared_strings,
            "bytes_of_strings_seen_in_multiple_shards": shared_bytes,
            "per_shard_unique_strings": per_shard_unique_counts[name],
        }

    schemes_report: dict[str, Any] = {}
    for scheme_name in sorted(scheme_occurrences):
        lengths = scheme_lengths[scheme_name]
        literal_bits = sum(length * math.log2(256) * count for length, count in lengths.items())
        decimal_bits = sum(length * math.log2(10) * count for length, count in lengths.items())
        checksum_bits = decimal_bits
        if scheme_name in ("isbn10", "isbn13", "issn"):
            total = sum(scheme_checksum[scheme_name].values())
            if scheme_name == "isbn10" and total:
                checksum_bits = (sum(9 * math.log2(10) * count for length, count in lengths.items() if length == 10)
                                 + sum(length * math.log2(10) * count for length, count in lengths.items() if length != 10))
            elif scheme_name == "isbn13" and total:
                checksum_bits = (sum(12 * math.log2(10) * count for length, count in lengths.items() if length == 13)
                                 + sum(length * math.log2(10) * count for length, count in lengths.items() if length != 13))
            elif scheme_name == "issn" and total:
                checksum_bits = (sum(7 * math.log2(10) * count for length, count in lengths.items() if length == 8)
                                 + sum(length * math.log2(10) * count for length, count in lengths.items() if length != 8))
        schemes_report[scheme_name] = {
            "rows_present": scheme_rows[scheme_name],
            "values": scheme_occurrences[scheme_name],
            "unique_values": len(scheme_unique[scheme_name]),
            "total_string_bytes": scheme_bytes[scheme_name],
            "unique_string_bytes": sum(len(value.encode()) for value in scheme_unique[scheme_name]),
            "values_per_row": rounded(scheme_occurrences[scheme_name] / row_count),
            "lengths": {str(key): value for key, value in sorted(lengths.items())},
            "checksum": dict(scheme_checksum[scheme_name]),
            "literal_bits_per_value": rounded(literal_bits / scheme_occurrences[scheme_name], 3),
            "decimal_bits_per_value": rounded(decimal_bits / scheme_occurrences[scheme_name], 3),
            "checksum_reduced_bits_per_value": rounded(checksum_bits / scheme_occurrences[scheme_name], 3),
            "checksum_reduced_bytes_per_row": rounded(checksum_bits / 8 / row_count, 4),
            "literal_bytes_per_row": rounded(literal_bits / 8 / row_count, 4),
        }

    token_entropy = entropy_bits(token_counts)
    total_tokens = token_title + token_author
    return {
        "rows": row_count,
        "shard_rows": shard_rows,
        "factor": {
            "positional_eligible_rows": factored_eligible,
            "positional_eligible_fraction": rounded(factored_eligible / row_count),
            "fallback_reason_counts": dict(fallback_reasons),
            "raw_core_json_bytes_per_row": rounded(raw_json_bytes / row_count),
            "factored_json_bytes_per_row": rounded(factored_json_bytes / row_count),
            "stored_string_bytes_per_row": rounded(stored_string_bytes / row_count),
            "structural_json_overhead_bytes_per_row": rounded(
                factored_json_bytes / row_count - stored_string_bytes / row_count),
            "raw_to_factored_saving_fraction": rounded(
                1 - factored_json_bytes / raw_json_bytes),
        },
        "tuple_duplication": {
            "unique_rows": len(tuple_hashes["row"]),
            "duplicate_rows": duplicate_rows,
            "cross_shard_duplicate_rows": cross_shard_duplicate_rows,
            "unique_display_tuples": len(tuple_hashes["display"]),
            "duplicate_display_rows": display_duplicate_rows,
            "unique_search_tuples": len(tuple_hashes["search"]),
            "duplicate_search_rows": search_duplicate_rows,
            "unique_identifier_tuples": len(tuple_hashes["identifiers"]),
            "duplicate_identifier_rows": ids_duplicate_rows,
        },
        "fields": fields_report,
        "search_redundancy": {
            "best_vs_search": {field: dict(search_pairs[field]) for field in sorted(search_pairs)},
            "comparisons": dict(search_comparisons),
            "search_bytes_per_row": {key: rounded(value / row_count)
                                     for key, value in sorted(search_bytes.items())},
            "preferred_fallback": dict(fallback_usage),
        },
        "identifiers": {
            "raw_claim_pairs": raw_claim_pairs,
            "unique_claim_pairs_per_row_sum": unique_claim_pairs,
            "duplicate_claim_pairs": duplicate_claim_pairs,
            "duplicate_claim_value_bytes": duplicate_claim_value_bytes,
            "duplicate_claim_value_bytes_per_row": rounded(
                duplicate_claim_value_bytes / row_count),
            "aarecord_id_equals_record_id": aarecord_eq_rid,
            "alias_scheme_equals_rid_suffix": alias_eq_rid,
            "record_id_schemes": dict(rid_schemes),
            "record_id_lengths": {str(key): value for key, value in sorted(rid_lengths.items())},
            "record_id_numeric_suffix_fraction": rounded(rid_numeric / row_count),
            "values_per_row": {str(key): value for key, value in sorted(id_values_per_row.items())},
            "schemes": schemes_report,
        },
        "normalized_search": {
            "raw_title_author_bytes_per_row": rounded(raw_title_author_bytes / row_count),
            "token_occurrences": total_tokens,
            "title_token_occurrences": token_title,
            "author_token_occurrences": token_author,
            "token_occurrences_per_row": rounded(total_tokens / row_count),
            "unique_tokens_sum_over_shards": token_unique_sum,
            "unique_tokens_global": len(token_counts),
            "token_entropy_bits_per_token": rounded(token_entropy / total_tokens, 4) if total_tokens else 0.0,
            "token_entropy_bytes_per_row": rounded(token_entropy / 8 / row_count),
        },
    }


def quantiles_from_hist(hist: Counter[int], numerators: tuple[float, ...]) -> dict[str, int]:
    items = sorted(hist.items())
    total = sum(hist.values())
    result: dict[str, int] = {}
    for numerator in numerators:
        target = max(1, math.ceil(numerator * total))
        seen = 0
        value = items[-1][0] if items else 0
        for length, count in items:
            seen += count
            if seen >= target:
                value = length
                break
        result[f"p{int(numerator * 100)}"] = value
    return result


def measure_compact_v3(paths: list[Path], prefixes: list[core.Prefix]) -> dict[str, Any]:
    totals: Counter[str] = Counter()
    per_shard: list[dict[str, Any]] = []
    posting_summary: dict[str, dict[str, Any]] = {}
    length_hist: dict[int, Counter[int]] = {2: Counter(), 3: Counter()}
    mask_counts: dict[int, Counter[int]] = {2: Counter(), 3: Counter()}
    gap_counts: dict[int, Counter[int]] = {2: Counter(), 3: Counter()}
    key_lengths: dict[int, Counter[int]] = {2: Counter(), 3: Counter()}
    position_bits = {2: {"comb": 0.0, "elias_fano": 0.0, "rice": 0.0, "packed": 0.0},
                     3: {"comb": 0.0, "elias_fano": 0.0, "rice": 0.0, "packed": 0.0}}
    total_rows = 0

    for path, prefix in zip(paths, prefixes, strict=True):
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            rows, rows_per_block, dictionary = db.execute(
                "SELECT rows,rows_per_block,dictionary FROM header WHERE family=? AND source=?",
                (prefix.key, prefix.sha256)).fetchone()
            if rows != prefix.rows or rows_per_block != 32:
                raise ValueError(f"Unexpected compact sample header: {path}")
            total_rows += rows
            page_size = db.execute("PRAGMA page_size").fetchone()[0]
            page_count = db.execute("PRAGMA page_count").fetchone()[0]
            freelist = db.execute("PRAGMA freelist_count").fetchone()[0]
            table_pages: dict[str, dict[str, int]] = {}
            for name, page_bytes, payload, unused, pages in db.execute(
                    "SELECT name,sum(pgsize),sum(payload),sum(unused),count(*) "
                    "FROM dbstat GROUP BY name ORDER BY name"):
                table_pages[str(name)] = {"page_bytes": int(page_bytes),
                                          "payload_bytes": int(payload),
                                          "unused_bytes": int(unused), "pages": int(pages)}
            display = db.execute(
                "SELECT count(*),sum(length(data)),min(length(data)),max(length(data)) "
                "FROM display").fetchone()
            dictionary_handle = zstd.ZstdDict(dictionary)
            display_raw_bytes = 0
            display_rows_seen = 0
            for (frame,) in db.execute("SELECT data FROM display ORDER BY number"):
                raw = compact.unpack(frame, dictionary_handle)
                display_raw_bytes += len(raw)
                display_rows_seen += len(raw.split(b"\n"))
            if display_rows_seen != rows:
                raise ValueError(f"Display row mismatch in {path}")
            shard: dict[str, Any] = {
                "shard": prefix.shard,
                "file_bytes": path.stat().st_size,
                "allocated_bytes": path.stat().st_blocks * 512,
                "page_size": page_size,
                "page_count": page_count,
                "freelist_pages": freelist,
                "rows": rows,
                "rows_per_block": rows_per_block,
                "dictionary_bytes": len(dictionary),
                "display_pages": table_pages.get("display", {}),
                "header_pages": table_pages.get("header", {}),
                "chunks_pages": table_pages.get("chunks", {}),
                "schema_pages": table_pages.get("sqlite_schema", {}),
                "display_blocks": int(display[0]),
                "display_frame_bytes": int(display[1]),
                "display_frame_min_bytes": int(display[2]),
                "display_frame_max_bytes": int(display[3]),
                "display_raw_bytes": display_raw_bytes,
            }
            for bits in (2, 3):
                frames = db.execute(
                    "SELECT high,part,data FROM chunks WHERE bits=? ORDER BY high,part",
                    (bits,)).fetchall()
                keys: list[bytes] = []
                raw_frame_bytes = 0
                comp_frame_bytes = 0
                high_bytes = 0
                key_bytes = 0
                posting_data_bytes = 0
                entry_count = 0
                posting_count = 0
                split_parts = 0
                entries_per_frame: list[int] = []
                varint_bytes = 0
                shard_position = {"comb": 0.0, "elias_fano": 0.0, "rice": 0.0, "packed": 0.0}
                shard_keys: set[bytes] = set()
                data_stream = bytearray()
                for high, part, frame in frames:
                    high_bytes += len(high)
                    if part > 0:
                        split_parts += 1
                    raw = compact.unpack(frame)
                    raw_frame_bytes += len(raw)
                    comp_frame_bytes += len(frame)
                    items = list(compact.entries(frame))
                    entries_per_frame.append(len(items))
                    for key, data in items:
                        keys.append(key)
                        shard_keys.add(key)
                        key_bytes += len(key)
                        posting_data_bytes += len(data)
                        data_stream.extend(data)
                        key_lengths[bits][len(key)] += 1
                        posting_list = list(compact.postings(data, bits, rows))
                        count = len(posting_list)
                        if not count:
                            raise ValueError("Empty posting list")
                        entry_count += 1
                        posting_count += count
                        length_hist[bits][count] += 1
                        gaps: list[int] = []
                        previous = 0
                        for line, mask in posting_list:
                            gap = line - previous
                            previous = line
                            gaps.append(gap)
                            gaps_counter = gap_counts[bits]
                            gaps_counter[gap] += 1
                            mask_counts[bits][mask] += 1
                            varint_bytes += varint_length(((gap - 1) << bits) | mask)
                        if gaps:
                            shard_position["comb"] += comb_bits(count, rows)
                            shard_position["elias_fano"] += elias_fano_bits(count, rows)
                            shard_position["rice"] += best_rice_bits(gaps)
                            width = max(1, max(gap - 1 for gap in gaps).bit_length())
                            shard_position["packed"] += count * width + 5
                sorted_keys = sorted(shard_keys)
                front_coded, common_prefix = front_code(sorted_keys)
                front_coded_zstd = zstd_size(front_coded)
                raw_keys_zstd = zstd_size(b"".join(key + b"\0" for key in sorted_keys))
                postings_zstd = zstd_size(bytes(data_stream))
                shard["text" if bits == 2 else "exact"] = {
                    "frames": len(frames),
                    "split_parts": split_parts,
                    "entries": entry_count,
                    "postings": posting_count,
                    "key_bytes": key_bytes,
                    "high_key_directory_bytes": high_bytes,
                    "posting_data_bytes": posting_data_bytes,
                    "raw_frame_bytes": raw_frame_bytes,
                    "compressed_frame_bytes": comp_frame_bytes,
                    "entries_per_frame_min": min(entries_per_frame) if entries_per_frame else 0,
                    "entries_per_frame_max": max(entries_per_frame) if entries_per_frame else 0,
                    "entries_per_frame_mean": rounded(entry_count / len(frames)) if frames else 0.0,
                    "unique_keys_in_frame_sample": len(sorted_keys),
                    "front_coded_keys_bytes": len(front_coded),
                    "front_coded_keys_zstd_bytes": front_coded_zstd,
                    "raw_keys_zstd_bytes": raw_keys_zstd,
                    "posting_data_zstd_bytes": postings_zstd,
                    "common_prefix_bytes": common_prefix,
                    "comb_bits": rounded(shard_position["comb"]),
                    "elias_fano_bits": rounded(shard_position["elias_fano"]),
                    "rice_bits": rounded(shard_position["rice"]),
                    "packed_gap_bits": rounded(shard_position["packed"]),
                    "varint_posting_bytes": varint_bytes,
                }
                for name in ("frames", "split_parts", "entries", "postings", "key_bytes",
                             "high_key_directory_bytes", "posting_data_bytes",
                             "raw_frame_bytes", "compressed_frame_bytes",
                             "unique_keys_in_frame_sample", "front_coded_keys_bytes",
                             "front_coded_keys_zstd_bytes", "raw_keys_zstd_bytes",
                             "posting_data_zstd_bytes", "common_prefix_bytes",
                             "varint_posting_bytes"):
                    totals[f"{bits}:{name}"] += int(shard["text" if bits == 2 else "exact"][name])
                for name, value in shard_position.items():
                    position_bits[bits][name] += value
            for table_name, table_values in table_pages.items():
                totals[f"dbstat:{table_name}:pages"] += table_values["pages"]
                totals[f"dbstat:{table_name}:page_bytes"] += table_values["page_bytes"]
                totals[f"dbstat:{table_name}:payload_bytes"] += table_values["payload_bytes"]
                totals[f"dbstat:{table_name}:unused_bytes"] += table_values["unused_bytes"]
            shard["logical_component_bytes"] = {
                "dictionary": len(dictionary),
                "display_frames": int(display[1]),
                "text_frames": int(shard["text"]["compressed_frame_bytes"]),
                "exact_frames": int(shard["exact"]["compressed_frame_bytes"]),
                "high_key_directory": int(shard["text"]["high_key_directory_bytes"])
                + int(shard["exact"]["high_key_directory_bytes"]),
            }
            logical = sum(shard["logical_component_bytes"].values())
            shard["sqlite_residual_bytes"] = path.stat().st_size - logical
            shard["bytes_per_row"] = {
                "logical_file": rounded(path.stat().st_size / rows),
                "allocated": rounded(path.stat().st_blocks * 512 / rows),
                "dictionary": rounded(len(dictionary) / rows),
                "display_frames": rounded(int(display[1]) / rows),
                "text_frames": rounded(shard["text"]["compressed_frame_bytes"] / rows),
                "exact_frames": rounded(shard["exact"]["compressed_frame_bytes"] / rows),
                "high_key_directory": rounded(
                    shard["logical_component_bytes"]["high_key_directory"] / rows),
                "sqlite_residual": rounded(shard["sqlite_residual_bytes"] / rows),
            }
            for key, value in shard["logical_component_bytes"].items():
                totals[f"component:{key}"] += value
            totals["file_bytes"] += path.stat().st_size
            totals["allocated_bytes"] += path.stat().st_blocks * 512
            totals["sqlite_residual_bytes"] += shard["sqlite_residual_bytes"]
            totals["display_blocks"] += int(display[0])
            totals["display_frame_bytes"] += int(display[1])
            totals["display_raw_bytes"] += display_raw_bytes
            totals["dictionary_bytes"] += len(dictionary)
            per_shard.append(shard)

    for bits in (2, 3):
        postings = totals[f"{bits}:postings"]
        entries = totals[f"{bits}:entries"]
        compressed = totals[f"{bits}:compressed_frame_bytes"]
        raw_frame = totals[f"{bits}:raw_frame_bytes"]
        mask_entropy_bits = entropy_bits(mask_counts[bits])
        gap_entropy_bits = entropy_bits(gap_counts[bits])
        posting_summary["text" if bits == 2 else "exact"] = {
            "frames": totals[f"{bits}:frames"],
            "split_parts": totals[f"{bits}:split_parts"],
            "unique_keys": entries,
            "postings": postings,
            "keys_per_row": rounded(entries / total_rows),
            "postings_per_row": rounded(postings / total_rows),
            "mean_posting_list_length": rounded(postings / entries),
            "list_length_quantiles": quantiles_from_hist(length_hist[bits], (0.5, 0.75, 0.9, 0.95, 0.99)),
            "max_list_length": max(length_hist[bits]) if length_hist[bits] else 0,
            "singleton_keys": length_hist[bits].get(1, 0),
            "singleton_key_fraction": rounded(length_hist[bits].get(1, 0) / entries),
            "mask_counts": {str(key): value for key, value in sorted(mask_counts[bits].items())},
            "mask_entropy_bits_per_posting": rounded(mask_entropy_bits / postings, 4),
            "gap_entropy_bits_per_posting": rounded(gap_entropy_bits / postings, 4),
            "varint_posting_bytes_per_posting": rounded(
                totals[f"{bits}:varint_posting_bytes"] / postings, 4),
            "key_length_mean": rounded(totals[f"{bits}:key_bytes"] / entries, 4),
            "key_length_quantiles": quantiles_from_hist(key_lengths[bits], (0.5, 0.9, 0.99)),
            "component_bytes_per_row": {
                "compressed_frames": rounded(compressed / total_rows),
                "raw_frames": rounded(raw_frame / total_rows),
                "posting_data": rounded(totals[f"{bits}:posting_data_bytes"] / total_rows),
                "keys_raw": rounded(totals[f"{bits}:key_bytes"] / total_rows),
                "high_key_directory": rounded(totals[f"{bits}:high_key_directory_bytes"] / total_rows),
                "front_coded_keys_raw": rounded(totals[f"{bits}:front_coded_keys_bytes"] / total_rows),
                "front_coded_keys_zstd": rounded(totals[f"{bits}:front_coded_keys_zstd_bytes"] / total_rows),
                "raw_keys_zstd": rounded(totals[f"{bits}:raw_keys_zstd_bytes"] / total_rows),
                "posting_data_zstd": rounded(totals[f"{bits}:posting_data_zstd_bytes"] / total_rows),
            },
            "succinct_floor_bits_per_posting": {
                "combinatorial_positions": rounded(position_bits[bits]["comb"] / postings, 4),
                "elias_fano_positions": rounded(position_bits[bits]["elias_fano"] / postings, 4),
                "optimal_rice_positions": rounded(position_bits[bits]["rice"] / postings, 4),
                "binary_packed_gaps": rounded(position_bits[bits]["packed"] / postings, 4),
            },
            "succinct_floor_bytes_per_row": {
                "combinatorial_positions_plus_masks": rounded(
                    (position_bits[bits]["comb"] + mask_entropy_bits) / 8 / total_rows),
                "elias_fano_positions_plus_masks": rounded(
                    (position_bits[bits]["elias_fano"] + mask_entropy_bits) / 8 / total_rows),
                "rice_positions_plus_masks": rounded(
                    (position_bits[bits]["rice"] + mask_entropy_bits) / 8 / total_rows),
                "measured_front_coded_keys_zstd_plus_combinatorial": rounded(
                    (totals[f"{bits}:front_coded_keys_zstd_bytes"]
                     + (position_bits[bits]["comb"] + mask_entropy_bits) / 8) / total_rows),
            },
        }
    sample = {
        "rows": total_rows,
        "file_bytes": totals["file_bytes"],
        "allocated_bytes": totals["allocated_bytes"],
        "bytes_per_row": {
            "logical_file": rounded(totals["file_bytes"] / total_rows),
            "allocated": rounded(totals["allocated_bytes"] / total_rows),
            "dictionary": rounded(totals["dictionary_bytes"] / total_rows),
            "display_frames": rounded(totals["display_frame_bytes"] / total_rows),
            "text_frames": rounded(totals["component:text_frames"] / total_rows),
            "exact_frames": rounded(totals["component:exact_frames"] / total_rows),
            "high_key_directory": rounded(totals["component:high_key_directory"] / total_rows),
            "sqlite_residual": rounded(totals["sqlite_residual_bytes"] / total_rows),
        },
        "logical_component_bytes": {
            "dictionary": totals["dictionary_bytes"],
            "display_frames": totals["display_frame_bytes"],
            "text_frames": totals["component:text_frames"],
            "exact_frames": totals["component:exact_frames"],
            "high_key_directory": totals["component:high_key_directory"],
        },
        "sqlite_residual_bytes": totals["sqlite_residual_bytes"],
        "allocated_bytes_per_row_median": rounded(sorted(
            shard["bytes_per_row"]["allocated"] for shard in per_shard)[len(per_shard) // 2]),
        "dbstat_pages": {
            table: {
                "pages": totals[f"dbstat:{table}:pages"],
                "page_bytes": totals[f"dbstat:{table}:page_bytes"],
                "payload_bytes": totals[f"dbstat:{table}:payload_bytes"],
                "unused_bytes": totals[f"dbstat:{table}:unused_bytes"],
            }
            for table in sorted({name.split(":")[1] for name in totals if name.startswith("dbstat:")})
        },
        "display": {
            "blocks": totals["display_blocks"],
            "frame_bytes": totals["display_frame_bytes"],
            "raw_bytes": totals["display_raw_bytes"],
            "raw_bytes_per_row": rounded(totals["display_raw_bytes"] / total_rows),
            "compressed_frame_bytes_per_row": rounded(totals["display_frame_bytes"] / total_rows),
            "compression_ratio": rounded(totals["display_raw_bytes"] / totals["display_frame_bytes"], 4),
        },
        "postings": posting_summary,
        "per_shard": per_shard,
    }
    return sample


def encode_column_value(value: object) -> bytes:
    if value is None:
        return b"\x01"
    if isinstance(value, str):
        encoded = value.encode()
        return b"\x02" + varint_bytes(len(encoded)) + encoded
    if isinstance(value, list):
        out = bytearray(b"\x03")
        write_varint(out, len(value))
        for item in value:
            if not isinstance(item, str):
                raise TypeError("Expected text list item")
            encoded = item.encode()
            write_varint(out, len(encoded))
            out.extend(encoded)
        return bytes(out)
    encoded = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()
    return b"\x04" + varint_bytes(len(encoded)) + encoded


def canonical_column_value(field: str, value: object) -> bytes:
    if field == "rid":
        if not isinstance(value, str):
            raise TypeError("Expected text record id")
        return b"S" + value.encode()
    if value is None:
        return b"N"
    if isinstance(value, str):
        return b"S" + value.encode()
    if isinstance(value, list):
        return b"L" + json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()
    return b"O" + json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()


def measure_columnar_prototype(references: list[Path], prefixes: list[core.Prefix]) -> dict[str, Any]:
    display_keys = sorted(compact.DISPLAY_KEYS)
    columns = ["rid", *["d:" + key for key in display_keys]]
    global_buffers: dict[str, bytearray] = {name: bytearray() for name in columns}
    per_shard_sizes: dict[str, list[int]] = {name: [] for name in columns}
    value_bytes: dict[str, dict[bytes, int]] = {name: {} for name in columns}
    value_ids: dict[str, array[int]] = {name: array("I") for name in columns}
    row_pieces: dict[str, list[bytes]] = {name: [] for name in columns}
    residual_rows: list[list[tuple[str, str]]] = []
    search_fields = [*(field + "_best_vs_search" for field in FIELDS),
                     "search_doi", "search_isbn13", "search_most_likely_language_code"]
    search_exceptions: dict[str, bytearray] = {field: bytearray() for field in search_fields}
    search_exception_values: dict[str, bytearray] = {field: bytearray() for field in search_exceptions}
    row_count = 0
    for shard, (reference, prefix) in enumerate(zip(references, prefixes, strict=True)):
        shard_buffers: dict[str, bytearray] = {name: bytearray() for name in columns}
        with closing(sqlite3.connect(reference.as_uri() + "?mode=ro", uri=True)) as db:
            core.receipt(db, prefix)
            rows = list(compact._reference_rows(db, prefix))
        for row in rows:
            row_count += 1
            row_values: dict[str, object] = {"rid": row.record_id}
            for key in display_keys:
                row_values["d:" + key] = row.display.get(key)
            for name in columns:
                value = row_values[name]
                encoded = encode_column_value(value)
                global_buffers[name].extend(encoded)
                shard_buffers[name].extend(encoded)
                if shard == 0:
                    row_pieces[name].append(encoded)
                canonical = canonical_column_value(name, value)
                mapping = value_bytes[name]
                identifier = mapping.get(canonical)
                if identifier is None:
                    identifier = len(mapping)
                    mapping[canonical] = identifier
                value_ids[name].append(identifier)
            residual = dict(row.identifiers)
            if residual.get("aarecord_id") == [row.record_id]:
                del residual["aarecord_id"]
            scheme, sep, suffix = row.record_id.partition(":")
            if sep and residual.get(scheme) == [suffix]:
                del residual[scheme]
            residual_rows.append([(key, item)
                                  for key, value in sorted(residual.items())
                                  for item in strings(value)])
            for field in FIELDS:
                key = field + "_best_vs_search"
                left = row.display.get(field + "_best")
                right = row.search.get("search_" + field)
                equal = left == right
                search_exceptions[key].append(0 if equal else 1)
                if not equal:
                    search_exception_values[key].extend(encode_column_value(right))
            for field, source in (
                    ("search_doi", row.identifiers.get("doi")),
                    ("search_isbn13", row.identifiers.get("isbn13")),
                    ("search_most_likely_language_code",
                     row.display.get("most_likely_language_codes"))):
                current = row.search.get(field)
                left = list(strings(current))
                right = list(strings(source))
                equal = left == right
                search_exceptions[field].append(0 if equal else 1)
                if not equal:
                    encoded = encode_column_value(current)
                    search_exception_values[field].extend(encoded)
        for name in columns:
            per_shard_sizes[name].append(zstd_size(bytes(shard_buffers[name])))

    fields_report: dict[str, Any] = {}
    for name in columns:
        raw = bytes(global_buffers[name])
        direct = zstd_size(raw)
        lzma_bytes = lzma_size(raw)
        direct_per_shard = sum(per_shard_sizes[name])
        mapping = value_bytes[name]
        values = sorted(mapping, key=lambda item: item)
        front_coded, _common = front_code(values)
        dict_zstd = zstd_size(front_coded)
        unique_count = len(values)
        bits = max(0, math.ceil(math.log2(unique_count))) if unique_count > 1 else 0
        ids_fixed_bytes = (row_count * bits + 7) // 8
        ids_stream = bytearray()
        if bits:
            accumulator = 0
            bit_count = 0
            for identifier in value_ids[name]:
                accumulator |= int(identifier) << bit_count
                bit_count += bits
                while bit_count >= 8:
                    ids_stream.append(accumulator & 255)
                    accumulator >>= 8
                    bit_count -= 8
            if bit_count:
                ids_stream.append(accumulator & 255)
        ids_zstd = zstd_size(bytes(ids_stream)) if ids_stream else 0
        ids_bytes = min(ids_fixed_bytes, ids_zstd) if ids_stream else 0
        dictionary_encoded = dict_zstd + ids_bytes
        best = min(direct, dictionary_encoded)
        fields_report[name] = {
            "raw_bytes_per_row": rounded(len(raw) / row_count),
            "zstd_stream_bytes_per_row": rounded(direct / row_count),
            "zstd_per_shard_bytes_per_row": rounded(direct_per_shard / row_count),
            "lzma_bytes_per_row": rounded(lzma_bytes / row_count),
            "unique_values": unique_count,
            "dictionary_front_coded_zstd_bytes_per_row": rounded(dict_zstd / row_count),
            "id_bits": bits,
            "ids_fixed_bytes_per_row": rounded(ids_fixed_bytes / row_count),
            "ids_zstd_bytes_per_row": rounded(ids_zstd / row_count),
            "dictionary_total_bytes_per_row": rounded(dictionary_encoded / row_count),
            "adaptive_min_bytes_per_row": rounded(best / row_count),
        }

    residuals: dict[str, dict[str, Any]] = {}
    scheme_set = sorted({scheme for entries in residual_rows for scheme, _ in entries})
    residual_direct_total = 0
    residual_lzma_total = 0
    for scheme in scheme_set:
        counts = bytearray()
        values = bytearray()
        value_counter: Counter[str] = Counter()
        for entries in residual_rows:
            scheme_row_values = [value for key, value in entries if key == scheme]
            counts.append(len(scheme_row_values))
            for value in scheme_row_values:
                encoded = value.encode()
                write_varint(values, len(encoded))
                values.extend(encoded)
                value_counter[value] += 1
        count_zstd = zstd_size(bytes(counts))
        values_zstd = zstd_size(bytes(values))
        total = count_zstd + values_zstd
        residual_direct_total += total
        residual_lzma_total += lzma_size(bytes(counts)) + lzma_size(bytes(values))
        residuals[scheme] = {
            "rows_with_scheme": sum(1 for byte in counts if byte),
            "values": sum(value_counter.values()),
            "unique_values": len(value_counter),
            "raw_values_bytes_per_row": rounded(len(values) / row_count),
            "zstd_counts_bytes_per_row": rounded(count_zstd / row_count),
            "zstd_values_bytes_per_row": rounded(values_zstd / row_count),
            "zstd_total_bytes_per_row": rounded(total / row_count),
        }

    search_report: dict[str, Any] = {}
    search_overhead_total = 0
    for field in search_exceptions:
        bitmap = bytes(search_exceptions[field])
        exceptions = bytes(search_exception_values[field])
        bitmap_zstd = zstd_size(bitmap)
        exceptions_zstd = zstd_size(exceptions)
        mismatch_count = sum(bitmap)
        search_overhead_total += bitmap_zstd + exceptions_zstd
        search_report[field] = {
            "exception_rows": mismatch_count,
            "exception_bitmap_zstd_bytes_per_row": rounded(bitmap_zstd / row_count),
            "exception_values_zstd_bytes_per_row": rounded(exceptions_zstd / row_count),
        }

    block_sizes = (32, 128, 1024, 4096, 10000)
    blocked: dict[str, Any] = {}
    for block_size in block_sizes:
        total = 0
        for name in columns:
            pieces = row_pieces[name]
            for start in range(0, len(pieces), block_size):
                total += zstd_size(b"".join(pieces[start:start + block_size]))
        blocked[str(block_size)] = rounded(total / len(row_pieces["rid"]))

    display_names = ["d:" + key for key in display_keys]
    display_direct = sum(zstd_size(bytes(global_buffers[name])) for name in display_names)
    display_lzma = sum(lzma_size(bytes(global_buffers[name])) for name in display_names)
    display_adaptive = sum(min(
        zstd_size(bytes(global_buffers[name])),
        fields_report[name]["dictionary_total_bytes_per_row"] * row_count)
        for name in display_names)
    rid_direct = zstd_size(bytes(global_buffers["rid"]))
    rid_lzma = lzma_size(bytes(global_buffers["rid"]))
    return {
        "rows": row_count,
        "columns": fields_report,
        "display_fields_only": {
            "zstd_stream_bytes_per_row": rounded(display_direct / row_count),
            "lzma_bytes_per_row": rounded(display_lzma / row_count),
            "adaptive_dictionary_bytes_per_row": rounded(display_adaptive / row_count),
        },
        "rid": {
            "zstd_stream_bytes_per_row": rounded(rid_direct / row_count),
            "lzma_bytes_per_row": rounded(rid_lzma / row_count),
            "raw_bytes_per_row": rounded(len(global_buffers["rid"]) / row_count),
        },
        "residual_identifiers": residuals,
        "residual_identifiers_zstd_bytes_per_row": rounded(residual_direct_total / row_count),
        "residual_identifiers_lzma_bytes_per_row": rounded(residual_lzma_total / row_count),
        "search_reconstruction": search_report,
        "search_reconstruction_overhead_bytes_per_row": rounded(search_overhead_total / row_count),
        "total_prototype_bytes_per_row": rounded(
            (display_direct + rid_direct + residual_direct_total + search_overhead_total) / row_count),
        "total_lzma_bytes_per_row": rounded(
            (display_lzma + rid_lzma + residual_lzma_total + search_overhead_total) / row_count),
        "total_dictionary_bytes_per_row": rounded(
            (display_adaptive + rid_direct + residual_direct_total + search_overhead_total) / row_count),
        "shard0_block_sizes_bytes_per_row": blocked,
    }


def measure_full_shards(full_paths: list[Path], block_samples: int, frame_samples: int) -> dict[str, Any]:
    if block_samples < 2 or frame_samples < 1:
        raise ValueError("Invalid full shard sample size")
    display_keys = sorted(compact.DISPLAY_KEYS)
    deep_columns = ["rid", *["d:" + key for key in display_keys]]
    deep_buffers: dict[str, bytearray] = {name: bytearray() for name in deep_columns}
    deep_residual_rows: list[list[tuple[str, str]]] = []
    result: dict[str, Any] = {"shards": [], "chunk_aggregate": {}, "display_sample": {},
                              "frame_sample": {}, "deep_columnar": {}}
    for path in full_paths:
        if not path.is_file():
            raise FileNotFoundError(f"Missing installed full segment: {path}")
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            family, rows, rows_per_block, dictionary = db.execute(
                "SELECT family,rows,rows_per_block,dictionary FROM header").fetchone()
            if not str(family).startswith(FAMILY) or rows_per_block != 32:
                raise ValueError(f"Unexpected full segment header: {path}")
            page_size = db.execute("PRAGMA page_size").fetchone()[0]
            page_count = db.execute("PRAGMA page_count").fetchone()[0]
            freelist = db.execute("PRAGMA freelist_count").fetchone()[0]
            chunk_aggregate: dict[str, Any] = {}
            for bits, count, high_bytes, data_bytes, min_bytes, max_bytes, max_part in db.execute(
                    "SELECT bits,count(*),sum(length(high)),sum(length(data)),"
                    "min(length(data)),max(length(data)),max(part) FROM chunks GROUP BY bits"):
                chunk_aggregate["text" if bits == 2 else "exact"] = {
                    "frames": int(count),
                    "high_key_directory_bytes": int(high_bytes),
                    "compressed_frame_bytes": int(data_bytes),
                    "min_frame_bytes": int(min_bytes),
                    "max_frame_bytes": int(max_bytes),
                    "max_part": int(max_part),
                    "bytes_per_row": rounded(int(data_bytes) / rows),
                }
            block_count = (rows + rows_per_block - 1) // rows_per_block
            block_numbers = sorted({round(index * (block_count - 1) / (block_samples - 1))
                                    for index in range(block_samples)})
            dictionary_handle = zstd.ZstdDict(dictionary)
            sampled_rows = 0
            display_frame_bytes = 0
            display_raw_bytes = 0
            raw_rows = 0
            positional_rows = 0
            alias_rows = 0
            rid_schemes: Counter[str] = Counter()
            scheme_rows: Counter[str] = Counter()
            scheme_values: Counter[str] = Counter()
            residual_values = 0
            keys_per_row: list[int] = []
            masks: Counter[int] = Counter()
            search_equalities: Counter[str] = Counter()
            field_bytes: Counter[str] = Counter()
            title_author_pairs: list[tuple[str, str]] = []
            for number in block_numbers:
                encoded = db.execute("SELECT data FROM display WHERE number=?",
                                     (number,)).fetchone()
                if encoded is None:
                    raise ValueError(f"Missing display block {number}")
                frame = encoded[0]
                display_frame_bytes += len(frame)
                raw = compact.unpack(frame, dictionary_handle)
                display_raw_bytes += len(raw)
                rows_in_block = raw.split(b"\n")
                raw_rows += len(rows_in_block)
                for raw_row in rows_in_block:
                    sampled_rows += 1
                    record = json.loads(raw_row)
                    if len(record) == 5:
                        positional_rows += 1
                        rid, values, extra, alias, ids_value = record
                        display = dict(zip(compact.DISPLAY_KEYS, values, strict=True))
                        search = dict(zip(compact.SEARCH_KEYS, extra, strict=True))
                        search.update(("search_" + key, display[key + "_best"]) for key in FIELDS)
                        identifiers = dict(ids_value)
                        identifiers["aarecord_id"] = [rid]
                        scheme, sep, suffix = rid.partition(":")
                        if alias:
                            if not sep:
                                raise ValueError("Aliased record id lacks scheme")
                            identifiers[scheme] = [suffix]
                            alias_rows += 1
                    else:
                        rid, display, search, identifiers = record
                    rid_schemes[rid.partition(":")[0] if ":" in rid else ""] += 1
                    for key, value in display.items():
                        if isinstance(value, str):
                            field_bytes["d:" + key] += len(value.encode())
                        elif isinstance(value, list):
                            field_bytes["d:" + key] += sum(len(item.encode()) for item in value
                                                          if isinstance(item, str))
                        else:
                            field_bytes["d:" + key] += len(json.dumps(
                                value, ensure_ascii=False, separators=(",", ":")))
                    for key in FIELDS:
                        best = display.get(key + "_best")
                        expected = search.get("search_" + key)
                        if best == expected:
                            search_equalities[key + ":best_eq_search"] += 1
                    if list(strings(search.get("search_doi"))) == list(strings(identifiers.get("doi"))):
                        search_equalities["search_doi_eq_ids"] += 1
                    if list(strings(search.get("search_isbn13"))) == list(strings(identifiers.get("isbn13"))):
                        search_equalities["search_isbn13_eq_ids"] += 1
                    if search.get("search_most_likely_language_code") == display.get("most_likely_language_codes"):
                        search_equalities["search_language_eq_display"] += 1
                    keys: dict[str, int] = {rid: 0}
                    for scheme_name, values in identifiers.items():
                        scheme_rows[scheme_name] += 1
                        for value in strings(values):
                            if not value:
                                continue
                            scheme_values[scheme_name] += 1
                            if scheme_name == "aarecord_id":
                                key, mask = value, 2
                            else:
                                key, mask = scheme_name + ":" + value, 4
                            keys[key] = keys.get(key, 0) | mask
                    keys[rid] = keys.get(rid, 0) | 1
                    for scheme_name in ("doi", "isbn13"):
                        for value in strings(search.get("search_" + scheme_name)):
                            if not value:
                                continue
                            key = scheme_name + ":" + value
                            keys[key] = keys.get(key, 0) | 4
                    keys_per_row.append(len(keys))
                    masks.update(keys.values())
                    residual = dict(identifiers)
                    if residual.get("aarecord_id") == [rid]:
                        del residual["aarecord_id"]
                    scheme_name, sep, suffix = rid.partition(":")
                    if sep and residual.get(scheme_name) == [suffix]:
                        del residual[scheme_name]
                    row_entries: list[tuple[str, str]] = []
                    for scheme_name, values in sorted(residual.items()):
                        for value in strings(values):
                            row_entries.append((scheme_name, value))
                            residual_values += 1
                    deep_residual_rows.append(row_entries)
                    deep_row_values: dict[str, object] = {"rid": rid}
                    for key in display_keys:
                        deep_row_values["d:" + key] = display.get(key)
                    for name in deep_columns:
                        deep_buffers[name].extend(encode_column_value(deep_row_values[name]))
                    if len(display) != len(compact.DISPLAY_KEYS):
                        raise ValueError("Unexpected display key count in full sample")
                    title_value = display.get("title_best")
                    author_value = display.get("author_best")
                    title_text = title_value if isinstance(title_value, str) else ""
                    author_text = author_value if isinstance(author_value, str) else ""
                    title_author_pairs.append((title_text, author_text))
            title_tokens, author_tokens, unique_tokens, _counts = token_stats(title_author_pairs)
            display_stats = {
                "rows": rows,
                "display_blocks": block_count,
                "block_samples": len(block_numbers),
                "sampled_rows": sampled_rows,
                "sampled_display_frame_bytes_per_row": rounded(display_frame_bytes / sampled_rows),
                "sampled_display_raw_bytes_per_row": rounded(display_raw_bytes / sampled_rows),
                "positional_rows": positional_rows,
                "nonpositional_rows": sampled_rows - positional_rows,
                "alias_rows": alias_rows,
                "alias_fraction": rounded(alias_rows / sampled_rows),
                "rid_schemes": dict(rid_schemes),
                "identifier_scheme_rows": dict(scheme_rows),
                "identifier_scheme_values": dict(scheme_values),
                "residual_identifier_values_per_row": rounded(residual_values / sampled_rows),
                "unique_exact_keys_per_row_mean": rounded(sum(keys_per_row) / sampled_rows),
                "unique_exact_keys_per_row_median": sorted(keys_per_row)[len(keys_per_row) // 2],
                "exact_masks": {str(key): value for key, value in sorted(masks.items())},
                "search_equal_counts": dict(search_equalities),
                "field_string_bytes_per_row": {key: rounded(value / sampled_rows)
                                               for key, value in sorted(field_bytes.items())},
                "token_occurrences_per_row": rounded((title_tokens + author_tokens) / sampled_rows),
                "title_token_occurrences_per_row": rounded(title_tokens / sampled_rows),
                "author_token_occurrences_per_row": rounded(author_tokens / sampled_rows),
                "sampled_unique_tokens": unique_tokens,
                "raw_bytes_per_row": rounded(path.stat().st_size / rows),
                "page_bytes_per_row": rounded(page_count * page_size / rows),
            }
            shard_frames: dict[str, Any] = {}
            metadata = db.execute(
                "SELECT bits,high,part FROM chunks ORDER BY bits,high,part").fetchall()
            for bits in (2, 3):
                keys_list = [(high, part) for frame_bits, high, part in metadata if frame_bits == bits]
                count = len(keys_list)
                if count == 0:
                    continue
                indexes = sorted({round(index * (count - 1) / (frame_samples - 1))
                                  for index in range(frame_samples)}) if frame_samples > 1 else [0]
                entries_total = 0
                postings_total = 0
                raw_total = 0
                comp_total = 0
                key_bytes = 0
                mask_counts: Counter[int] = Counter()
                gap_counts: Counter[int] = Counter()
                comb_total = 0.0
                ef_total = 0.0
                rice_total = 0.0
                entry_counts: list[int] = []
                posting_counts: list[int] = []
                for index in indexes:
                    high, part = keys_list[index]
                    frame_row = db.execute(
                        "SELECT data FROM chunks WHERE bits=? AND high=? AND part=?",
                        (bits, high, part)).fetchone()
                    if frame_row is None:
                        raise ValueError("Missing sampled chunk frame")
                    frame = frame_row[0]
                    raw = compact.unpack(frame)
                    raw_total += len(raw)
                    comp_total += len(frame)
                    fields = iter(raw.split(b"\0"))
                    items = list(zip(fields, fields, strict=True))
                    entry_counts.append(len(items))
                    frame_postings = 0
                    for key, data in items:
                        key_bytes += len(key)
                        posting_list = list(compact.postings(data, bits, rows))
                        posting_total = len(posting_list)
                        frame_postings += posting_total
                        gaps: list[int] = []
                        previous = 0
                        for line, mask in posting_list:
                            gap = line - previous
                            previous = line
                            gaps.append(gap)
                            gap_counts[gap] += 1
                            mask_counts[mask] += 1
                        if gaps:
                            comb_total += comb_bits(posting_total, rows)
                            ef_total += elias_fano_bits(posting_total, rows)
                            rice_total += best_rice_bits(gaps)
                    entries_total += len(items)
                    postings_total += frame_postings
                    posting_counts.append(frame_postings)
                mask_entropy = entropy_bits(mask_counts)
                gap_entropy = entropy_bits(gap_counts)
                shard_frames["text" if bits == 2 else "exact"] = {
                    "frames": count,
                    "sampled_frames": len(indexes),
                    "sampled_entries": entries_total,
                    "sampled_postings": postings_total,
                    "mean_entries_per_frame": rounded(entries_total / len(indexes)),
                    "mean_postings_per_frame": rounded(postings_total / len(indexes)),
                    "min_postings_per_frame": min(posting_counts),
                    "max_postings_per_frame": max(posting_counts),
                    "frame_bytes_mean": rounded(comp_total / len(indexes)),
                    "frame_raw_bytes_mean": rounded(raw_total / len(indexes)),
                    "compressed_bytes_per_posting_sampled": rounded(comp_total / postings_total),
                    "key_bytes_per_entry_sampled": rounded(key_bytes / entries_total),
                    "unique_entries_estimate": round(entries_total / len(indexes) * count),
                    "postings_estimate": round(postings_total / len(indexes) * count),
                    "postings_per_row_estimate": rounded(postings_total / len(indexes) * count / rows),
                    "comb_positions_bytes_per_posting": rounded(comb_total / 8 / postings_total),
                    "elias_fano_positions_bytes_per_posting": rounded(ef_total / 8 / postings_total),
                    "rice_positions_bytes_per_posting": rounded(rice_total / 8 / postings_total),
                    "mask_counts_sampled": {str(key): value for key, value in sorted(mask_counts.items())},
                    "mask_entropy_bits_per_posting": rounded(mask_entropy / postings_total, 4),
                    "gap_entropy_bits_per_posting": rounded(gap_entropy / postings_total, 4),
                }
            result["shards"].append({
                "file_bytes": path.stat().st_size,
                "allocated_bytes": path.stat().st_blocks * 512,
                "rows": rows,
                "page_size": page_size,
                "page_count": page_count,
                "freelist_pages": freelist,
                "dictionary_bytes": len(dictionary),
                "chunk_aggregate": chunk_aggregate,
                "display_sample": display_stats,
                "frame_sample": shard_frames,
            })

    residual_schemes = sorted({scheme for entries in deep_residual_rows for scheme, _ in entries})
    residual_summary: dict[str, Any] = {}
    residual_zstd_total = 0
    for scheme in residual_schemes:
        counts = bytearray()
        values = bytearray()
        counter: Counter[str] = Counter()
        for entries in deep_residual_rows:
            row_values = [value for key, value in entries if key == scheme]
            counts.append(len(row_values))
            for value in row_values:
                encoded = value.encode()
                write_varint(values, len(encoded))
                values.extend(encoded)
                counter[value] += 1
        total = zstd_size(bytes(counts)) + zstd_size(bytes(values))
        residual_zstd_total += total
        residual_summary[scheme] = {
            "rows_with_scheme": sum(1 for byte in counts if byte),
            "values": sum(counter.values()),
            "zstd_bytes_per_row": rounded(total / len(deep_residual_rows)),
        }
    display_names = ["d:" + key for key in display_keys]
    deep_count = len(deep_residual_rows)
    deep_columns_report: dict[str, Any] = {}
    for name in ["rid", *display_names]:
        raw = bytes(deep_buffers[name])
        deep_columns_report[name] = {
            "raw_bytes_per_row": rounded(len(raw) / deep_count),
            "zstd_bytes_per_row": rounded(zstd_size(raw) / deep_count),
            "lzma_bytes_per_row": rounded(lzma_size(raw) / deep_count),
        }
    display_zstd = sum(deep_columns_report[name]["zstd_bytes_per_row"] * deep_count
                       for name in display_names)
    display_lzma = sum(deep_columns_report[name]["lzma_bytes_per_row"] * deep_count
                       for name in display_names)
    display_raw = sum(deep_columns_report[name]["raw_bytes_per_row"] * deep_count
                      for name in display_names)
    rid_zstd = deep_columns_report["rid"]["zstd_bytes_per_row"] * deep_count
    rid_lzma = deep_columns_report["rid"]["lzma_bytes_per_row"] * deep_count
    result["deep_columnar"] = {
        "rows": deep_count,
        "display_fields_raw_bytes_per_row": rounded(display_raw / deep_count),
        "display_fields_zstd_bytes_per_row": rounded(display_zstd / deep_count),
        "display_fields_lzma_bytes_per_row": rounded(display_lzma / deep_count),
        "rid_zstd_bytes_per_row": rounded(rid_zstd / deep_count),
        "rid_lzma_bytes_per_row": rounded(rid_lzma / deep_count),
        "residual_identifiers_zstd_bytes_per_row": rounded(
            residual_zstd_total / deep_count),
        "residual_identifiers": residual_summary,
        "columns": deep_columns_report,
    }
    return result


def weighted(values: list[tuple[float, float]]) -> float:
    denominator = sum(weight for _value, weight in values)
    if denominator <= 0:
        return 0.0
    return sum(value * weight for value, weight in values) / denominator


def build_projections(reference: dict[str, Any], compact_sample: dict[str, Any],
                      columnar: dict[str, Any], full: dict[str, Any]) -> dict[str, Any]:
    shards = full["shards"]
    full_rows = sum(int(shard["rows"]) for shard in shards)
    full_bytes = sum(int(shard["file_bytes"]) for shard in shards)
    full_allocated = sum(int(shard["allocated_bytes"]) for shard in shards)
    rows = reference["rows"]
    sample_rows = compact_sample["rows"]
    full_actual_bpr = full_bytes / full_rows
    chunk_bpr: dict[str, float] = {}
    high_bpr: dict[str, float] = {}
    for kind in ("text", "exact"):
        chunk_bpr[kind] = sum(int(shard["chunk_aggregate"][kind]["compressed_frame_bytes"])
                              for shard in shards) / full_rows
        high_bpr[kind] = sum(int(shard["chunk_aggregate"][kind]["high_key_directory_bytes"])
                             for shard in shards) / full_rows
    deep_display_frame_bpr = weighted([
        (float(shard["display_sample"]["sampled_display_frame_bytes_per_row"]), int(shard["rows"]))
        for shard in shards])
    deep_display_raw_bpr = weighted([
        (float(shard["display_sample"]["sampled_display_raw_bytes_per_row"]), int(shard["rows"]))
        for shard in shards])
    deep_tokens_per_row = weighted([
        (float(shard["display_sample"]["token_occurrences_per_row"]), int(shard["rows"]))
        for shard in shards])
    deep_exact_keys_per_row = weighted([
        (float(shard["display_sample"]["unique_exact_keys_per_row_mean"]), int(shard["rows"]))
        for shard in shards])
    deep_residual_values_per_row = weighted([
        (float(shard["display_sample"]["residual_identifier_values_per_row"]), int(shard["rows"]))
        for shard in shards])
    deep_alias_fraction = weighted([
        (float(shard["display_sample"]["alias_fraction"]), int(shard["rows"]))
        for shard in shards])
    full_residual_estimate = (full_actual_bpr - chunk_bpr["text"] - chunk_bpr["exact"]
                              - high_bpr["text"] - high_bpr["exact"] - deep_display_frame_bpr)
    sample_residual = compact_sample["bytes_per_row"]["sqlite_residual"]

    sample_text_postings_bpr = compact_sample["postings"]["text"]["postings"] / sample_rows
    sample_tokens_per_row = reference["normalized_search"]["token_occurrences"] / rows
    posting_to_token_ratio = sample_text_postings_bpr / sample_tokens_per_row
    full_text_postings_bpr = deep_tokens_per_row * posting_to_token_ratio
    full_exact_postings_bpr = deep_exact_keys_per_row

    frame_rates: dict[str, dict[str, float]] = {}
    for kind in ("text", "exact"):
        entries = [(shard["frame_sample"][kind]["mean_entries_per_frame"],
                    float(shard["chunk_aggregate"][kind]["frames"])) for shard in shards]
        key_lengths = [(shard["frame_sample"][kind]["key_bytes_per_entry_sampled"],
                        float(shard["frame_sample"][kind]["sampled_entries"]))
                       for shard in shards]
        comb = [(shard["frame_sample"][kind]["comb_positions_bytes_per_posting"],
                 float(shard["frame_sample"][kind]["sampled_postings"])) for shard in shards]
        ef = [(shard["frame_sample"][kind]["elias_fano_positions_bytes_per_posting"],
               float(shard["frame_sample"][kind]["sampled_postings"])) for shard in shards]
        rice = [(shard["frame_sample"][kind]["rice_positions_bytes_per_posting"],
                 float(shard["frame_sample"][kind]["sampled_postings"])) for shard in shards]
        mask_bits = [(shard["frame_sample"][kind]["mask_entropy_bits_per_posting"],
                      float(shard["frame_sample"][kind]["sampled_postings"])) for shard in shards]
        mean_entries = weighted(entries)
        mean_key_length = weighted(key_lengths)
        total_frames = sum(int(shard["chunk_aggregate"][kind]["frames"]) for shard in shards)
        key_raw_bpr = mean_entries * total_frames / full_rows * mean_key_length
        sample_key_ratio = (
            compact_sample["postings"][kind]["component_bytes_per_row"]["front_coded_keys_zstd"]
            / compact_sample["postings"][kind]["component_bytes_per_row"]["keys_raw"])
        key_comp_bpr = key_raw_bpr * sample_key_ratio
        frame_rates[kind] = {
            "mean_entries_per_frame": rounded(mean_entries, 4),
            "mean_key_length": rounded(mean_key_length, 4),
            "key_raw_bytes_per_row": rounded(key_raw_bpr, 4),
            "sample_key_compression_ratio": rounded(sample_key_ratio, 4),
            "key_compressed_bytes_per_row": rounded(key_comp_bpr, 4),
            "comb_positions_bytes_per_posting": rounded(weighted(comb), 4),
            "elias_fano_positions_bytes_per_posting": rounded(weighted(ef), 4),
            "rice_positions_bytes_per_posting": rounded(weighted(rice), 4),
            "mask_entropy_bits_per_posting": rounded(weighted(mask_bits), 4),
        }

    posting_floors: dict[str, Any] = {}
    for kind, postings_bpr in (("text", full_text_postings_bpr), ("exact", full_exact_postings_bpr)):
        rates = frame_rates[kind]
        mask_bytes = postings_bpr * rates["mask_entropy_bits_per_posting"] / 8
        floors = {
            "postings_per_row_estimate": rounded(postings_bpr, 4),
            "key_compressed_bytes_per_row": rates["key_compressed_bytes_per_row"],
            "mask_bytes_per_row": rounded(mask_bytes, 4),
        }
        for name, key in (("combinatorial", "comb_positions_bytes_per_posting"),
                          ("elias_fano", "elias_fano_positions_bytes_per_posting"),
                          ("rice", "rice_positions_bytes_per_posting")):
            position = postings_bpr * rates[key]
            floors[name + "_floor_bytes_per_row"] = rounded(
                position + rates["key_compressed_bytes_per_row"] + mask_bytes, 4)
        floors["compact_v3_actual_bytes_per_row"] = rounded(chunk_bpr[kind], 4)
        floors["compact_v3_actual_plus_directory_bytes_per_row"] = rounded(
            chunk_bpr[kind] + high_bpr[kind], 4)
        posting_floors[kind] = floors

    sample_display_prototype = (
        columnar["display_fields_only"]["zstd_stream_bytes_per_row"]
        + columnar["rid"]["zstd_stream_bytes_per_row"]
        + columnar["residual_identifiers_zstd_bytes_per_row"]
        + columnar["search_reconstruction_overhead_bytes_per_row"])
    sample_display_lzma = (
        columnar["display_fields_only"]["lzma_bytes_per_row"]
        + columnar["rid"]["lzma_bytes_per_row"]
        + columnar["residual_identifiers_lzma_bytes_per_row"]
        + columnar["search_reconstruction_overhead_bytes_per_row"])
    deep_columnar = full["deep_columnar"]
    deep_display_prototype = (
        deep_columnar["display_fields_zstd_bytes_per_row"]
        + deep_columnar["rid_zstd_bytes_per_row"]
        + deep_columnar["residual_identifiers_zstd_bytes_per_row"]
        + columnar["search_reconstruction_overhead_bytes_per_row"])
    deep_display_lzma = (
        deep_columnar["display_fields_lzma_bytes_per_row"]
        + deep_columnar["rid_lzma_bytes_per_row"]
        + deep_columnar["residual_identifiers_zstd_bytes_per_row"]
        + columnar["search_reconstruction_overhead_bytes_per_row"])
    sqlite_overhead_assumption = rounded(sample_residual, 4)
    full_overhead_estimate = rounded(full_residual_estimate, 4)
    posting_floor_combinatorial = (posting_floors["text"]["combinatorial_floor_bytes_per_row"]
                                   + posting_floors["exact"]["combinatorial_floor_bytes_per_row"])
    posting_floor_rice = (posting_floors["text"]["rice_floor_bytes_per_row"]
                          + posting_floors["exact"]["rice_floor_bytes_per_row"])
    long_zstd = sample_display_prototype + sqlite_overhead_assumption + posting_floor_combinatorial
    long_lzma = sample_display_lzma + sqlite_overhead_assumption + posting_floor_combinatorial
    deep_zstd = deep_display_prototype + sqlite_overhead_assumption + posting_floor_combinatorial
    deep_lzma = deep_display_lzma + sqlite_overhead_assumption + posting_floor_combinatorial
    deep_zstd_full_overhead = deep_display_prototype + max(0.0, full_overhead_estimate) + posting_floor_combinatorial
    best_measured_zstd = min(long_zstd, deep_zstd)
    best_measured_lzma = min(long_lzma, deep_lzma)
    best_measured = best_measured_lzma

    def corpus(bytes_per_row: float) -> dict[str, float]:
        total = bytes_per_row * FULL_CORPUS_ROWS
        return {"bytes": round(total), "GiB": rounded(total / (1 << 30), 3),
                "TiB": rounded(total / (1 << 40), 4)}

    targets: dict[str, Any] = {}
    for target in (100, 60, 40):
        if best_measured_zstd <= target:
            status = "qualified_by_measured_columnar_zstd_plus_succinct_floor"
            why = (f"best measured columnar zstd prototype plus succinct posting floor is "
                   f"{best_measured_zstd:.2f} B/row, below {target} B/row")
        elif best_measured <= target:
            status = "borderline_only_with_long_stream_and_stronger_compressor"
            why = (f"best measured columnar zstd prototype is {best_measured_zstd:.2f} B/row "
                   f"(above {target}); lzma proxy on the optimistic 120k long-stream prototype is "
                   f"{long_lzma:.2f} B/row (below {target}), while the deep block-scale lzma proxy "
                   f"is {deep_lzma:.2f} B/row (above {target})")
        else:
            status = "no_measured_path"
            if target == 40:
                why = (f"succinct posting floor alone is {posting_floor_combinatorial:.2f} B/row "
                       f"and columnar display text fields alone are {sample_display_lzma:.2f} B/row "
                       f"(lzma proxy); best candidate {best_measured:.2f} B/row exceeds {target}")
            else:
                why = (f"best measured candidate is {best_measured:.2f} B/row (lzma proxy on "
                       f"long-stream sample), deep block-scale lzma proxy is {deep_lzma:.2f} B/row, "
                       f"and columnar zstd prototypes are {best_measured_zstd:.2f}-{deep_zstd:.2f} B/row, "
                       f"all above {target}")
        targets[str(target)] = {
            "target_bytes_per_row": target,
            "compact_v3_full_actual_gap_bytes_per_row": rounded(full_actual_bpr - target, 3),
            "long_stream_zstd_gap_bytes_per_row": rounded(long_zstd - target, 3),
            "long_stream_lzma_gap_bytes_per_row": rounded(long_lzma - target, 3),
            "deep_block_scale_zstd_gap_bytes_per_row": rounded(deep_zstd - target, 3),
            "deep_block_scale_lzma_gap_bytes_per_row": rounded(deep_lzma - target, 3),
            "status": status,
            "reason": why,
        }

    return {
        "full_corpus_rows": FULL_CORPUS_ROWS,
        "compact_v3": {
            "sample_bytes_per_row": compact_sample["bytes_per_row"],
            "full_shard_actual_bytes_per_row": rounded(full_actual_bpr, 4),
            "full_shard_allocated_bytes_per_row": rounded(full_allocated / full_rows, 4),
            "full_shard_display_frame_sample_bytes_per_row": rounded(deep_display_frame_bpr, 4),
            "full_shard_display_raw_sample_bytes_per_row": rounded(deep_display_raw_bpr, 4),
            "full_shard_chunk_data_bytes_per_row": {kind: rounded(value, 4)
                                                    for kind, value in chunk_bpr.items()},
            "full_shard_chunk_directory_bytes_per_row": {kind: rounded(value, 4)
                                                         for kind, value in high_bpr.items()},
            "full_shard_residual_overhead_estimate_bytes_per_row": full_overhead_estimate,
        },
        "full_shard_deep_sample": {
            "rows_sampled_per_shard": full["shards"][0]["display_sample"]["sampled_rows"],
            "tokens_per_row": rounded(deep_tokens_per_row, 4),
            "unique_exact_keys_per_row": rounded(deep_exact_keys_per_row, 4),
            "residual_identifier_values_per_row": rounded(deep_residual_values_per_row, 4),
            "alias_fraction": rounded(deep_alias_fraction, 4),
            "display_frame_bytes_per_row": rounded(deep_display_frame_bpr, 4),
            "display_columnar_sample_rows": deep_columnar["rows"],
        },
        "postings_floors": posting_floors,
        "display_prototype": {
            "sample_120k_layout": "120000 rows, 12 shards concatenated into one stream per column",
            "sample_120k_zstd_bytes_per_row": rounded(sample_display_prototype, 4),
            "sample_120k_lzma_bytes_per_row": rounded(sample_display_lzma, 4),
            "deep_sample_layout": "8160 sampled rows across two installed full shards, one stream per column",
            "deep_sample_zstd_bytes_per_row": rounded(deep_display_prototype, 4),
            "deep_sample_lzma_bytes_per_row": rounded(deep_display_lzma, 4),
            "sqlite_overhead_assumption_bytes_per_row": sqlite_overhead_assumption,
            "full_shard_residual_overhead_sensitivity_bytes_per_row": full_overhead_estimate,
        },
        "posting_floor_totals": {
            "combinatorial_positions_plus_masks_plus_keys_bytes_per_row": rounded(
                posting_floor_combinatorial, 4),
            "rice_positions_plus_masks_plus_keys_bytes_per_row": rounded(posting_floor_rice, 4),
            "compact_v3_actual_text_plus_exact_bytes_per_row": rounded(
                chunk_bpr["text"] + chunk_bpr["exact"], 4),
        },
        "candidate_totals": {
            "long_stream_columnar_zstd_plus_combinatorial_posting_floor_bytes_per_row": rounded(long_zstd, 3),
            "long_stream_columnar_lzma_plus_combinatorial_posting_floor_bytes_per_row": rounded(long_lzma, 3),
            "deep_columnar_zstd_plus_combinatorial_posting_floor_bytes_per_row": rounded(deep_zstd, 3),
            "deep_columnar_lzma_plus_combinatorial_posting_floor_bytes_per_row": rounded(deep_lzma, 3),
            "deep_columnar_zstd_with_full_shard_overhead_sensitivity_bytes_per_row": rounded(
                deep_zstd_full_overhead, 3),
            "projected_full_corpus": {
                "compact_v3_actual": corpus(full_actual_bpr),
                "long_stream_columnar_zstd": corpus(long_zstd),
                "long_stream_columnar_lzma": corpus(long_lzma),
                "deep_columnar_zstd": corpus(deep_zstd),
                "deep_columnar_lzma": corpus(deep_lzma),
            },
        },
        "targets": targets,
    }


def file_sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


class _Terminated(BaseException):
    def __init__(self, signum: int) -> None:
        super().__init__(signum)
        self.signum = signum


@contextmanager
def _graceful_signals() -> Generator[None]:
    handled = (signal.SIGTERM, signal.SIGHUP, signal.SIGINT, signal.SIGQUIT)
    previous = {sig: signal.getsignal(sig) for sig in handled}

    def handler(signum: int, _frame: object) -> None:
        for sig in handled:
            signal.signal(sig, signal.SIG_DFL)
        raise _Terminated(signum)

    for sig in handled:
        signal.signal(sig, handler)
    try:
        yield
    except _Terminated as exc:
        print(
            "interrupted: stopping after the current unit; reusable derived scratch "
            "samples are kept; rerun the same command to resume",
            file=sys.stderr, flush=True,
        )
        os.kill(os.getpid(), exc.signum)
    finally:
        for sig, disposition in previous.items():
            signal.signal(sig, disposition)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
        epilog="Ctrl-C stops after the current unit, keeps reusable derived scratch "
               "samples, and dies by the signal (shell status 130 for SIGINT). "
               "A second Ctrl-C forces immediate exit.",
    )
    parser.add_argument(
        "--strata-root", type=Path, default=REPO / ".work" / "tmp" / "strata",
        help="Directory containing pinned reference sample DBs for shards 1-11",
    )
    parser.add_argument(
        "--shard0-reference", type=Path,
        default=REPO / "metadata_core.aarecords_metadata.db",
        help="Reference SQLite catalog for shard 0",
    )
    parser.add_argument(
        "--full-dir", type=Path, default=REPO / "metadata-full",
        help="Directory containing installed full compact v3 segments",
    )
    parser.add_argument(
        "--scratch", type=Path, default=REPO / ".work" / "tmp" / "density-v3",
        help="Scratch directory for compact v3 sample databases",
    )
    parser.add_argument(
        "--output", type=Path,
        default=REPO / "benchmarks" / "metadata-density.json",
        help="Path for the deterministic JSON receipt",
    )
    parser.add_argument(
        "--full-blocks", type=int, default=128,
        help="Display blocks sampled per full shard",
    )
    parser.add_argument(
        "--deep-frames", type=int, default=16,
        help="Chunk frames sampled per kind per full shard",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    references, prefixes = paths_and_prefixes(args)
    print("building or reusing compact v3 samples", file=sys.stderr, flush=True)
    v3_paths = ensure_v3_samples(references, prefixes, args.scratch)
    print("measuring reference rows", file=sys.stderr, flush=True)
    reference = measure_reference(references, prefixes)
    print("measuring compact v3 sample", file=sys.stderr, flush=True)
    compact_sample = measure_compact_v3(v3_paths, prefixes)
    print("measuring columnar prototype", file=sys.stderr, flush=True)
    columnar = measure_columnar_prototype(references, prefixes)
    print("sampling installed full segments", file=sys.stderr, flush=True)
    full_paths = [args.full_dir / f"{FAMILY}__{shard}.db" for shard in (0, 1)]
    full = measure_full_shards(full_paths, args.full_blocks, args.deep_frames)
    print("building projections", file=sys.stderr, flush=True)
    projections = build_projections(reference, compact_sample, columnar, full)
    receipt = {
        "schema": "metadata-density-v1",
        "family": FAMILY,
        "method": {
            "script": "benchmarks/measure_metadata_density.py",
            "sample_rows_per_shard": core.PREFIX_ROWS,
            "shards": list(SHARDS),
            "full_shards": [0, 1],
            "full_display_blocks_per_shard": args.full_blocks,
            "deep_frames_per_kind_per_shard": args.deep_frames,
            "zstd_compression_level": ZSTD_LEVEL,
            "lzma_preset": 6,
        },
        "versions": {
            "python": sys.version.split()[0],
            "sqlite": sqlite3.sqlite_version,
            "zstd": zstd.zstd_version,
        },
        "inputs": {
            "full_shard_files": [
                {"name": path.name, "bytes": path.stat().st_size, "rows": shard["rows"]}
                for path, shard in zip(full_paths, full["shards"], strict=True)
            ],
            "compact_v3_sample_sha256": {
                prefix.key: file_sha256(path)
                for prefix, path in zip(prefixes, v3_paths, strict=True)
            },
        },
        "reference_sample": reference,
        "compact_v3_sample": compact_sample,
        "columnar_prototype": columnar,
        "full_shards": full,
        "projections": projections,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=args.output.parent,
                                       prefix=f".{args.output.name}.build-") as folder:
        candidate = Path(folder) / args.output.name
        candidate.write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n")
        os.replace(candidate, args.output)
    print(f"wrote {args.output}", file=sys.stderr, flush=True)
    return 0


if __name__ == "__main__":
    with _graceful_signals():
        raise SystemExit(main())
