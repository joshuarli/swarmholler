"""Fetch a bounded batch of archived .torrent metadata and index verified files.

    python3 gather_manifests.py torrents.json --limit 18

Repeat to continue. Missing replays wait 24 hours, transient errors five minutes.
Server backoff persists across runs. No torrent payloads or peer connections are involved.
"""

import argparse
import json
import os
import re
import shutil
import sqlite3
import tempfile
import time
from collections import defaultdict, deque
from collections.abc import Mapping
from contextlib import closing
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from http.client import HTTPException, HTTPMessage
from pathlib import Path
from typing import IO, NotRequired, TypedDict
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener

import archive_map

CACHE = Path(__file__).resolve().parent / "manifests"
DEFAULT_GROUPS = "libgen_rs_non_fic,libgen_rs_fic,libgen_li_magazines,libgen_li_standarts,libgen_li_comics,upload"
MAX_BYTES = 128 * 1024**2


class ManifestRecord(TypedDict):
    btih: str
    display_name: str
    group_name: str
    url: str
    obsolete: int
    is_metadata: NotRequired[int]
    torrent_size: NotRequired[int]


def read_inventory(path: Path) -> list[ManifestRecord]:
    payload: object = json.loads(path.read_bytes())
    if not isinstance(payload, list):
        raise ValueError("Expected an inventory array")
    records: list[ManifestRecord] = []
    for row in payload:
        if not isinstance(row, dict):
            raise ValueError("Expected an inventory record")
        fields = {key: value for key, value in row.items() if isinstance(key, str)}
        btih = fields["btih"]
        name = fields["display_name"]
        group = fields["group_name"]
        url = fields["url"]
        obsolete = fields["obsolete"]
        if not (
            isinstance(btih, str) and isinstance(name, str)
            and isinstance(group, str) and isinstance(url, str)
            and isinstance(obsolete, int)
        ):
            raise ValueError("Invalid manifest inventory fields")
        record = ManifestRecord(
            btih=btih, display_name=name, group_name=group, url=url, obsolete=obsolete,
        )
        if "is_metadata" in fields:
            is_metadata = fields["is_metadata"]
            if not isinstance(is_metadata, int):
                raise ValueError("Invalid manifest metadata flag")
            record["is_metadata"] = is_metadata
        if "torrent_size" in fields:
            size = fields["torrent_size"]
            if not isinstance(size, int):
                raise ValueError("Invalid manifest byte size")
            record["torrent_size"] = size
        records.append(record)
    return records


class ReplayOnly(HTTPRedirectHandler):
    def redirect_request(
        self, req: Request, fp: IO[bytes], code: int, msg: str,
        headers: HTTPMessage, newurl: str,
    ) -> Request | None:
        if not newurl.startswith("https://web.archive.org/web/"):
            raise ValueError("Redirect outside archived replay")
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def retry_seconds(value: str | None) -> float:
    if not value:
        return 0
    if value.strip().isdigit():
        return int(value)
    try:
        return max(
            0, (parsedate_to_datetime(value) - datetime.now(UTC)).total_seconds()
        )
    except (TypeError, ValueError, OverflowError):
        return 0


def fetch(row: Mapping[str, object], target: Path, snapshot: str) -> None:
    url = row["url"]
    if not isinstance(url, str) or not url.startswith(
        "https://annas-archive.gl/dyn/small_file/torrents/"
    ) or not url.endswith(".torrent"):
        raise ValueError("Unexpected source URL")
    with tempfile.TemporaryDirectory(dir=CACHE) as folder:
        tmp = Path(folder) / target.name
        replay = f"https://web.archive.org/web/{snapshot}id_/{url}"
        with (
            build_opener(ReplayOnly()).open(replay, timeout=45) as response,
            tmp.open("wb") as dst,
        ):
            if response.status != 200:
                raise ValueError(f"Unexpected status {response.status}")
            while block := response.read(65536):
                if dst.tell() + len(block) > MAX_BYTES:
                    raise ValueError("Oversize manifest")
                dst.write(block)
        for _ in archive_map.entries(tmp, target.stem):
            pass
        try:
            os.link(tmp, target)
        except FileExistsError:
            # A concurrent import won. add() verifies the winning manifest.
            pass


def run(args: argparse.Namespace) -> bool:
    CACHE.mkdir(exist_ok=True)
    records = read_inventory(args.inventory)
    groups = list(dict.fromkeys(args.groups.split(",")))
    unknown = set(groups) - {row["group_name"] for row in records}
    if unknown:
        raise SystemExit("Unknown groups: " + ", ".join(sorted(unknown)))
    pending: defaultdict[str, deque[ManifestRecord]] = defaultdict(deque)
    archive_map.build(args.inventory, [])
    with closing(sqlite3.connect(archive_map.DB, timeout=30)) as db:
        db.execute(
            "create table if not exists backoff (key text primary key, until real)"
        )

        def cooldown(key: str, seconds: float) -> None:
            with db:
                db.execute(
                    "insert or replace into backoff values(?,?)",
                    (key, time.time() + seconds),
                )

        deferred = dict(
            db.execute("select key,until from backoff where until>?", (time.time(),))
        )
        if "*" in deferred:
            raise SystemExit(
                f"Wayback backoff active for {int(deferred['*'] - time.time()) + 1} seconds"
            )
        done = {row[0] for row in db.execute("select btih from releases")}
        for r in records:
            h = r["btih"].lower()
            if (
                r["group_name"] in groups
                and not r["obsolete"]
                and not r["is_metadata"]
                and h not in done
                and (h not in deferred or (CACHE / (h + ".torrent")).exists())
            ):
                pending[r["group_name"]].append(r)
        queue = deque(g for g in groups if pending[g])
        attempted = imported = hits = failures = 0
        while queue and attempted < args.limit:
            group = queue.popleft()
            row = pending[group].popleft()
            if pending[group]:
                queue.append(group)
            h = row["btih"].lower()
            target = CACHE / (h + ".torrent")
            if shutil.disk_usage(CACHE).free < 1024**3:
                raise SystemExit("Low disk space")
            attempted += 1
            print(group, row["display_name"], flush=True)
            try:
                if not target.exists():
                    if attempted > 1:
                        time.sleep(args.interval)
                    fetch(row, target, args.snapshot)
                count = archive_map.add(
                    db, target, (h, row["display_name"], group, row["url"])
                )
                imported += 1
                hits += count or 0
                print("Verified", h, "MD5 paths", count, flush=True)
                failures = 0
            except HTTPError as exc:
                print(exc, flush=True)
                exc.close()
                delay = retry_seconds(exc.headers.get("Retry-After"))
                if exc.code in (403, 429, 503) or delay:
                    cooldown("*", max(60, delay))
                    print(
                        "Stopping. Retry after at least",
                        max(60, delay),
                        "seconds",
                    )
                    break
                cooldown(h, 86400 if exc.code in (404, 410) else 300)
                if exc.code >= 500:
                    failures += 1
            except (HTTPException, URLError, TimeoutError, ConnectionError) as exc:
                cooldown(h, 300)
                print(exc, flush=True)
                failures += 1
            except ValueError as exc:
                cooldown(h, 3600)
                print(exc, flush=True)
            if failures >= 3:
                cooldown("*", 60)
                break
            if failures:
                time.sleep(2**failures)
        print("attempted", attempted, "imported", imported, "new MD5 paths", hits)
        return attempted != imported


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inventory", type=Path)
    parser.add_argument(
        "--groups", default=DEFAULT_GROUPS, help="comma-separated inventory groups"
    )
    parser.add_argument(
        "--limit", type=int, default=18, help="maximum manifest attempts"
    )
    parser.add_argument("--snapshot", default="20261210000000")
    parser.add_argument(
        "--interval",
        type=float,
        default=2,
        help="seconds between downloads (minimum 1)",
    )
    args = parser.parse_args()
    if (
        args.limit < 1
        or not args.interval >= 1
        or not re.fullmatch("[0-9]{14}", args.snapshot)
    ):
        parser.error("Invalid limit, interval or snapshot")
    raise SystemExit(int(run(args)))
