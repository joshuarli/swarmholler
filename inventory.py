"""Small live summary of the local catalogs. No network requests."""

import hashlib
import json
import re
import sqlite3
from collections import defaultdict
from collections.abc import Iterable
from contextlib import closing
from pathlib import Path
from typing import TypedDict

import aa_dois
import federation
import mirror_manifests
import native_aa
import scimag

ROOT = Path(__file__).resolve().parent
SOURCE_SHA256 = "d492c4c6ad0efa7a81bf60b1f4fbb1c78b4e93263d64cb02cbd430b1e358e78f"


class Coverage(TypedDict):
    snapshot: str
    profile: str
    expected_rows: dict[str, int]
    matched_rows: dict[str, int]
    missing: list[str]
    conflicts: list[str]
    unknown: list[str]


def metadata_coverage(rows: Iterable[tuple[str, str, int]]) -> Coverage:
    """Match native shard declarations against the snapshot without scanning items."""
    raw = Path(__file__).with_name("metadata_source.json").read_bytes()
    if hashlib.sha256(raw).hexdigest() != SOURCE_SHA256:
        raise ValueError("Metadata manifest does not match the pinned snapshot")
    source = json.loads(raw)
    installed: dict[str, list[tuple[str, int]]] = defaultdict(list)
    for name, digest, count in rows:
        installed[name].append((digest, count))
    expected: dict[str, int] = defaultdict(int)
    matched: dict[str, int] = defaultdict(int)
    missing = []
    conflicts = []
    for part in source["partitions"]:
        name, family = part["name"], part["collection"]
        expected[family] += part["rows"]
        declarations = installed.pop(name, [])
        if not declarations:
            missing.append(name)
        elif declarations != [(part["sha256"], part["rows"])]:
            conflicts.append(name)
        else:
            matched[family] += part["rows"]
    return Coverage(snapshot=source["snapshot"], profile="native-legacy",
                expected_rows=dict(expected), matched_rows={k: matched[k] for k in expected},
                missing=missing, conflicts=conflicts, unknown=sorted(installed))


def progress() -> list[tuple[str, str, int]]:
    info = []
    for source in ("journals.log", "first-book.log", "sync.log"):
        path = ROOT / "aa-index" / source
        if not path.is_file():
            continue
        with path.open("rb") as stream:
            stream.seek(max(0, path.stat().st_size - 65536))
            text = stream.read().decode("utf8", "replace")
        if source == "sync.log":
            steps = list(re.finditer(
                r"^(aarecords[^ ]+) (\d+) new records pending commit", text, re.M
            ))
            if steps and "Traceback" not in text:
                name, n = steps[-1][1], steps[-1][2]
                if not isinstance(name, str):
                    raise ValueError("inventory progress log lacks a shard name")
                info.append((name, "importing", int(n)))
            if "Traceback" in text or "Paused before" in text:
                info.append(("sync.log", "check log", 0))
        if "Status Legend:" in text:
            text = text.rsplit("Status Legend:", 1)[1]
        steps = list(re.finditer(
            r"\((\d+)%\) CN:[^\n]*\nFILE: [^\n]*?/(aarecords[^/\s]+[.]json[.]gz)",
            text,
            re.S,
        ))
        if steps:
            name = steps[-1][2]
            if not isinstance(name, str):
                raise ValueError("inventory download log lacks a shard name")
            info.append((name, "download", int(steps[-1][1])))
    return info


def report() -> dict[str, object]:
    data = {}
    for k in federation.installed():
        if k == "native":
            continue
        with closing(
            sqlite3.connect(federation.DATABASES[k].as_uri() + "?mode=ro", uri=True)
        ) as db:
            table = "papers" if k in ("arxiv", "iacr") else "books"
            data[k] = db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
    declarations: list[tuple[str, str, int]] = []
    for file in native_aa.databases():
        with closing(sqlite3.connect(file.as_uri() + "?mode=ro", uri=True)) as db:
            declarations.extend(db.execute("select name,sha256,records from shards"))
    shards = {name: count for name, _, count in declarations}
    if shards:
        data["native"] = sum(shards.values())
    return dict(
        catalogs=data,
        manifests=mirror_manifests.status(),
        progress=[row for row in progress() if row[0] not in shards],
        shards=shards,
        metadata_coverage=metadata_coverage(declarations),
        scimag=scimag.status()["count"],
        scihub=aa_dois.status().get("indexed", 0),
    )


if __name__ == "__main__":
    print(json.dumps(report(), indent=2))
