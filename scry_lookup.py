"""Explicit network lookup via the Scry MCP endpoint."""

import json
import os
import re
import sys
import urllib.request
from pathlib import Path
from urllib.parse import quote, unquote

from catalog_types import json_object


def _json_list(value: object) -> list[object]:
    if not isinstance(value, list):
        raise ValueError("Expected a Scry JSON array")
    return [item for item in value]


def _field(value: object, key: str) -> object:
    if not isinstance(value, dict):
        raise ValueError("Expected a Scry JSON object")
    for name, field in value.items():
        if isinstance(name, str) and name == key:
            return field
    raise KeyError(key)


def _text(value: object) -> str:
    if not isinstance(value, str):
        raise ValueError("Expected Scry text")
    return value


def _strings(value: object) -> list[str]:
    return [_text(item) for item in _json_list(value)]


def scry_sql(sql: str, max_seconds: int) -> str:
    key = os.environ.get("SCRY_API_KEY", "").strip()
    path = Path.home() / ".scry-key"
    if not key and path.is_file():
        key = path.read_text().strip()
    if not key:
        raise SystemExit("Set SCRY_API_KEY for online lookup.")
    payload = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": "sql",
            "arguments": {"sql": sql, "max_seconds": max_seconds},
        },
    }
    req = urllib.request.Request(
        "https://mcp.scry.io",
        data=json.dumps(payload).encode(),
        headers={
            "Authorization": "Bearer " + key,
            "Accept": "application/json, text/event-stream",
            "Content-Type": "application/json",
        },
    )
    with urllib.request.urlopen(req, timeout=30) as response:
        raw = response.read().decode()
    if not raw.lstrip().startswith("{"):
        raw = next(
            line[5:].strip() for line in raw.splitlines() if line.startswith("data:")
        )
    obj = json_object(raw)
    result = obj.get("result")
    if "error" in obj or (isinstance(result, dict) and result.get("isError")):
        raise SystemExit(
            "Scry rejected the query. Check your account and search terms."
        )
    content = _json_list(_field(result, "content"))
    return _text(_field(content[0], "text"))


FAMILIES = ("files", "journals", "metadata")


def parse_doi(value: str) -> str | None:
    value = value.strip()
    if re.match(r"^https?://(?:dx\.)?doi\.org/", value, re.IGNORECASE):
        value = unquote(value.split("/", 3)[3])
    value = re.sub(r"^doi:\s*", "", value, flags=re.IGNORECASE).lower()
    if re.fullmatch(r"10\.[0-9]{4,9}/[^\s\x00-\x1f]+", value):
        return value
    return None


def record(row: list[object], requested_doi: str | None) -> dict[str, object]:
    keys = (
        "title",
        "author",
        "year",
        "lang",
        "format",
        "record_id",
        "content_type",
        "family",
    )
    hit = dict(zip(keys, row))
    rid = _text(hit["record_id"])
    hit["source_id"] = "Scry"
    snapshot, has_file, has_paper_fulltext, filesize, md5, sha1, sha256 = row[9:]
    hit.update(
        snapshot=snapshot,
        has_file=bool(has_file),
        has_paper_fulltext=bool(has_paper_fulltext),
        filesize=filesize,
    )
    # These are identifiers merged by the upstream catalogue. Never promote a
    # candidate digest to a download selector, even if the list has one entry.
    for algorithm, values, length in (
        ("md5", md5, 32),
        ("sha1", sha1, 40),
        ("sha256", sha256, 64),
    ):
        candidates = sorted(
            {
                v.lower()
                for v in _strings(values)
                if len(v) == length
                and re.fullmatch("[a-fA-F0-9]+", v)
                and algorithm + ":" + v.lower() != rid.lower()
            }
        )
        if candidates:
            hit[algorithm + "_candidates"] = candidates
    if re.fullmatch("md5:[0-9a-fA-F]{32}", rid):
        hit["md5"] = rid[4:].lower()
    # Identifier arrays can contain noisy matches. Prefer an exact query or the
    # DOI key, and otherwise offer a link only for a single unambiguous DOI.
    dois = {value for raw in _strings(row[8]) if (value := parse_doi(raw))}
    doi = requested_doi or parse_doi(rid)
    if not doi and len(dois) == 1:
        doi = next(iter(dois))
    if doi:
        hit["doi"] = doi
        hit["url"] = "https://doi.org/" + quote(doi, safe="/:;()")
    elif dois:
        hit["doi_candidates"] = sorted(dois)
    return hit


def lookup(
    q: str,
    title: str,
    author: str,
    limit: int | str,
    family: str = "files",
    content_type: str | None = None,
) -> list[dict[str, object]]:
    if family not in FAMILIES:
        raise ValueError("Unknown Scry family")
    q = q.strip()
    doi = parse_doi(q)
    if doi and family == "files":
        family = "journals"
    conditions = [f"family='{family}'"]
    if doi:
        # Encode even legacy DOI suffixes with punctuation as a constant.
        conditions.append(f"has(doi, unhex('{doi.encode().hex()}'))")
        q = ""
    isbn = re.sub(
        r"[- ]", "", re.sub(r"^isbn(?:-1[03])?:?\s*", "", q, flags=re.I)
    ).upper()
    if re.fullmatch(r"97[89][0-9]{10}", isbn):
        conditions.append(f"has(isbn13,'{isbn}')")
        q = ""
    elif re.fullmatch(r"[0-9]{9}[0-9X]", isbn):
        conditions.append(f"has(identifiers['isbn10'],'{isbn}')")
        q = ""
    if q.lower().startswith("md5:"):
        q = q[4:]
    if re.fullmatch("[0-9a-fA-F]{32}", q):
        conditions.append(f"record_id='md5:{q.lower()}'")
        q = ""
    # Use only Unicode letters and numbers for generated SQL literals.
    tokens = []
    for field, text in [("search_text_lc", q), ("title", title), ("author", author)]:
        for word in re.findall(r"[^\W_]+", text.lower())[:16]:
            if not word.isalnum():
                continue
            if re.search("[\u3040-\u30ff\u3400-\u9fff]", word):
                if len(word) < 2:
                    raise ValueError("Use at least two CJK characters")
                conditions.append(f"search_text_cjk LIKE '%{word}%'")
            else:
                tokens.append(word)
            if field != "search_text_lc":
                conditions.append(f"positionCaseInsensitiveUTF8({field},'{word}')>0")
    if tokens:
        conditions.append(
            "hasAllTokens(search_text_lc,tokens('" + " ".join(tokens) + "'))"
        )
    if len(conditions) == 1:
        return []
    if content_type:
        if not re.fullmatch("[a-z_]{1,64}", content_type):
            raise ValueError("Invalid content type")
        conditions.append(f"content_type='{content_type}'")
    sql = (
        """SELECT title, author, year, arrayStringConcat(language_codes,','), extension, record_id, content_type, family, doi,
    snapshot, has_file, has_paper_fulltext, filesize, identifiers['md5'], identifiers['sha1'], identifiers['sha256']
    FROM books.catalog WHERE """
        + " AND ".join(conditions)
        + f" LIMIT {max(1, min(int(limit), 100))}"
    )
    result = json_object(scry_sql(sql, max_seconds=10))
    if result.get("deadline_partial"):
        print("Scry timed out. Results may be incomplete.", file=sys.stderr)
    return [record(_json_list(row), doi) for row in _json_list(result["rows"])]
