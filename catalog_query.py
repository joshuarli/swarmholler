"""Build a literal, field-aware FTS5 query shared by the offline catalogs."""

import re
from collections.abc import Iterator
from itertools import islice


def query_tokens(q: str, title: str, author: str) -> Iterator[tuple[str, str, bool]]:
    for column, text in [("", q), ("title", title), ("author", author)]:
        for match in islice(re.finditer(r"[^\W_]+\*?", text[:256]), 20):
            token = match[0]
            yield column, token.rstrip("*"), token.endswith("*")


def match_expression(q: str, title: str, author: str) -> str:
    return " AND ".join(
        (column + ":" if column else "") + '"' + token + '"' + ("*" if prefix else "")
        for column, token, prefix in query_tokens(q, title, author)
    )
