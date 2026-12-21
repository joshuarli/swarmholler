"""Resumable, rate-limited mirror of the pinned .torrent inventory only."""

import argparse
import fcntl
import heapq
import json
import os
import re
import shutil
import sqlite3
import time
from collections import Counter
from collections.abc import Mapping, Set
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextlib import closing
from http.client import HTTPException
from pathlib import Path
from urllib.error import HTTPError

import archive_map
from gather_manifests import CACHE, ManifestRecord, fetch, read_inventory, retry_seconds
from releases import INVENTORY

WORKERS = 2
INTERVAL = 4
RESERVE = 24 * 1024**3


Priority = tuple[bool, int, int, int, str]
Task = tuple[float, Priority, int]


def releases(path: Path) -> dict[str, ManifestRecord]:
    records = read_inventory(path)
    by_hash = {row["btih"].lower(): row for row in records}
    if len(records) != len(by_hash) or any(
        not re.fullmatch("[0-9a-f]{40}", h) for h in by_hash
    ):
        raise ValueError("Expected distinct v1 infohashes")
    return by_hash


def cache_files() -> set[str]:
    return {
        p.stem for p in CACHE.glob("*.torrent") if re.fullmatch("[a-f0-9]{40}", p.stem)
    }


def status(path: Path = INVENTORY) -> dict[str, int] | None:
    if not path.is_file() or not archive_map.DB.exists():
        return None
    records = releases(path)
    with closing(sqlite3.connect(archive_map.DB.as_uri() + "?mode=ro", uri=True)) as db:
        indexed = {h for (h,) in db.execute("select btih from releases")}
    done = indexed & cache_files() & records.keys()
    return dict(
        verified=len(done),
        total=len(records),
        active=sum(not records[h]["obsolete"] for h in done),
        active_total=sum(not r["obsolete"] for r in records.values()),
        bytes=sum(records[h]["torrent_size"] for h in done),
    )


def prepare(
    db: sqlite3.Connection, records: Mapping[str, ManifestRecord], path: Path,
) -> set[str]:
    done = {str(h) for (h,) in db.execute("select btih from releases") if isinstance(h, str)}
    cached = cache_files()
    for h, r in records.items():
        name = r["display_name"]
        if h not in cached and Path(name).name == name:
            saved = path.parent / name
            if saved.is_file():
                try:
                    for _ in archive_map.entries(saved, h):
                        pass
                except ValueError:
                    continue
                os.link(saved, CACHE / (h + ".torrent"))
                cached.add(h)
    # A release in the reverse index need not still have a cached manifest.
    return done & cached


def queue(
    records: Mapping[str, ManifestRecord],
    done: Set[str],
    cached: Set[str],
    deferred: Mapping[str, float],
) -> list[Task]:
    tasks: list[Task] = []
    position: Counter[tuple[int, str]] = Counter()
    for h, row in records.items():
        if h in done:
            continue
        when = 0 if h in cached else deferred.get(h, 0)
        # Rotate through collections rather than starving the largest files.
        group = (row["obsolete"], row["group_name"])
        priority = (
            h not in cached,
            row["obsolete"],
            position[group],
            row["torrent_size"],
            h,
        )
        position[group] += 1
        tasks.append((when, priority, 0))
    heapq.heapify(tasks)
    return tasks


def run(path: Path) -> None:
    records = releases(path)
    CACHE.mkdir(exist_ok=True)
    with (
        (CACHE / "mirror.lock").open("a+") as lock,
        closing(sqlite3.connect(archive_map.DB, timeout=60)) as db,
    ):
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        archive_map.build(path, [])
        db.execute(
            "create table if not exists backoff (key text primary key, until real)"
        )
        deferred = dict(
            db.execute("select key,until from backoff where until>?", (time.time(),))
        )
        until = deferred.pop("*", 0)
        done = prepare(db, records, path)
        tasks = queue(records, done, cache_files(), deferred)
        print(
            "Starting with", len(done), "verified;", len(tasks), "remaining", flush=True
        )

        def cooldown(key: str, deadline: float) -> None:
            with db:
                db.execute(
                    "insert or replace into backoff values(?,?)", (key, deadline)
                )

        active: dict[Future[Path], tuple[Priority, int]] = {}
        consecutive = 0
        next_start: float = 0
        with ThreadPoolExecutor(WORKERS) as pool:
            while tasks or active:
                now = time.time()
                delay = (
                    max(0, next_start - now, until - now, tasks[0][0] - now)
                    if tasks
                    else 60
                )
                if tasks and len(active) < WORKERS and delay == 0:
                    if shutil.disk_usage(CACHE).free < RESERVE:
                        raise SystemExit("Paused below 24 GiB free. Rerun to resume.")
                    _, priority, attempt = heapq.heappop(tasks)
                    h = priority[-1]
                    target = CACHE / (h + ".torrent")
                    if not target.exists():
                        next_start = now + INTERVAL
                    active[pool.submit(get, records[h], target)] = (priority, attempt)
                    continue
                if not active:
                    time.sleep(min(delay, 60))
                    continue
                ready, _ = wait(
                    active,
                    timeout=60 if len(active) == WORKERS else min(60, delay),
                    return_when=FIRST_COMPLETED,
                )
                for job in ready:
                    priority, attempt = active.pop(job)
                    h = priority[-1]
                    row = records[h]
                    try:
                        target = job.result()
                        count = archive_map.add(
                            db,
                            target,
                            (h, row["display_name"], row["group_name"], row["url"]),
                        )
                        with db:
                            db.execute("delete from backoff where key=?", (h,))
                        done.add(h)
                        print(
                            time.strftime("%FT%T"),
                            len(done),
                            row["display_name"],
                            h,
                            count or 0,
                            flush=True,
                        )
                        consecutive = 0
                    except (OSError, ValueError, HTTPException) as exc:
                        code = exc.code if isinstance(exc, HTTPError) else 0
                        pause: float = 0
                        if isinstance(exc, HTTPError):
                            pause = retry_seconds(exc.headers.get("Retry-After"))
                            exc.close()
                        if code not in (404, 410):
                            consecutive += 1
                        if code in (403, 429, 503) or pause or consecutive >= 3:
                            # Simultaneous connection failures are one outage.
                            if until <= time.time() or pause:
                                cooldown_seconds = max(
                                    pause,
                                    min(3600, 120 * 2 ** min(5, consecutive // 4)),
                                )
                                until = max(until, time.time() + cooldown_seconds)
                                print("Waiting until", time.ctime(until), flush=True)
                                cooldown("*", until)
                        delay = 86400 if code in (404, 410) else 300 * (attempt + 1)
                        retry = time.time() + delay
                        cooldown(h, retry)
                        print("Deferred", h, str(exc), flush=True)
                        if (
                            attempt < 2
                            and code not in (404, 410)
                            and not isinstance(exc, ValueError)
                        ):
                            heapq.heappush(tasks, (retry, priority, attempt + 1))
        print(
            "Finished pass:",
            len(done),
            "verified;",
            len(records) - len(done),
            "unresolved",
            flush=True,
        )


def get(row: Mapping[str, object], target: Path) -> Path:
    if not target.exists():
        fetch(row, target, "20261210000000")
    return target


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--status", action="store_true")
    args = parser.parse_args()
    if args.status:
        print(json.dumps(status()))
    else:
        run(INVENTORY)
