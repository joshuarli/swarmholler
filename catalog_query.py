"""Build a literal, field-aware FTS5 query shared by the offline catalogs."""

import re
from itertools import islice


def match_expression(q: str, title: str, author: str) -> str:
    clauses: list[str] = []
    for prefix, text in [("", q), ("title:", title), ("author:", author)]:
        for match in islice(re.finditer(r"[^\W_]+\*?", text[:256]), 20):
            token = match[0]
            suffix = "*" if token.endswith("*") else ""
            clauses.append(prefix + '"' + token.rstrip("*") + '"' + suffix)
    return " AND ".join(clauses)
