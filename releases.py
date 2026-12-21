"""Resolve deterministic source IDs and native paths against a pinned inventory."""

import re
from collections.abc import Iterable, Iterator, Mapping
from functools import lru_cache
from pathlib import Path

import archive_map
from catalog_types import object_fields, text_field

ROOT = Path(__file__).resolve().parent
INVENTORY = ROOT / "aa-index/torrents.json"


@lru_cache(maxsize=1)
def _inventory(path: Path, mtime: int) -> dict[archive_map.ReleaseKey, archive_map.ReleaseRef | None]:
    return archive_map.inventory(path)


def inventory() -> dict[archive_map.ReleaseKey, archive_map.ReleaseRef | None]:
    return (
        _inventory(INVENTORY, INVENTORY.stat().st_mtime_ns)
        if INVENTORY.is_file()
        else {}
    )


def ref(name: archive_map.ReleaseKey | None) -> dict[str, str] | None:
    entry = inventory().get(name) if name is not None else None
    if entry is None:
        return None
    btih, name, group, url = entry
    return dict(btih=btih, name=name, url=url, group_name=group)


def libgen_release(hit: Mapping[str, object]) -> dict[str, object] | None:
    match = re.fullmatch(r"libgenrs:(fiction|nonfiction):(\d+)", str(hit["source_id"]))
    if not match:
        return None
    start = int(match[2]) // 1000 * 1000
    name = f"f_{start}.torrent" if match[1] == "fiction" else f"r_{start:03d}.torrent"
    group = "libgen_rs_fic" if match[1] == "fiction" else "libgen_rs_non_fic"
    release = ref((group, name))
    if not release:
        return None
    return dict(hit, **release, match_hash=True)


def native_releases(hit: Mapping[str, object]) -> Iterator[dict[str, object]]:
    records = hit.get("torrent_paths", [])
    if not isinstance(records, Iterable):
        raise TypeError("Native torrent paths must be iterable")
    for i, raw in enumerate(records):
        record = object_fields(raw)
        raw_path = record.get("torrent_path")
        path = raw_path if isinstance(raw_path, str) else None
        name = Path(path).name if path is not None else ""
        release = ref(path) or ref(name)
        if not release or record.get("file_level2"):
            continue
        filename = record.get("file_level1")
        source_id = f"native:{hit['md5']}:{i}"
        if isinstance(filename, str) and filename:
            yield dict(hit, **release, source_id=source_id, native_file=filename)
        elif release["group_name"].startswith(("libgen_li_", "libgen_rs_")):
            # AA often names only a release. Resolve nothing until a unique
            # filename in the verified manifest matches the record MD5.
            yield dict(hit, **release, source_id=source_id, match_hash=True)


def cached_manifest(hit: Mapping[str, object], peers: bool = False) -> Path:
    from gather_manifests import CACHE, fetch
    from manifests import retrieve

    name = text_field(hit, "name")
    path = INVENTORY.parent / Path(name).name
    if path.is_file():
        return path
    btih = text_field(hit, "btih")
    target = CACHE / (btih + ".torrent")
    if target.is_file():
        return target
    release = ref(btih + ".torrent")
    if not peers and release and release["btih"] == btih:
        CACHE.mkdir(exist_ok=True)
        fetch(release, target, "20261210000000")
        return target
    return retrieve(btih, CACHE, name, peers)
