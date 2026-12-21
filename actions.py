"""Explicit, user-initiated downloads for the loopback interface."""

import re
import subprocess
import threading
from collections.abc import Mapping
from pathlib import Path

import open_papers
import retrieval
import scimag_fetch
from catalog_types import text_field
from federation import BookSearch, sources
from releases import cached_manifest

DOWNLOADS = Path(__file__).resolve().parent / "downloads"
CAPACITY = threading.BoundedSemaphore(2)


def save(args: Mapping[str, object], search: BookSearch | None) -> dict[str, str]:
    mode = args.get("mode")
    if not CAPACITY.acquire(blocking=False):
        return {"error": "Two transfers are already running."}
    try:
        if mode == "open":
            path = open_papers.download(text_field(args, "doi"), DOWNLOADS)
        elif mode == "scimag":
            from scimag import lookup

            doi = text_field(args, "doi")
            hits = lookup(doi)
            if len(hits) != 1 or hits[0]["md5"] != args["md5"]:
                raise ValueError("No unique file matching this edition")
            path = scimag_fetch.download(doi, DOWNLOADS)
        elif mode == "file":
            digest = text_field(args, "md5")
            if not re.fullmatch("[0-9a-f]{32}", digest):
                raise ValueError("Invalid catalog MD5")
            choices = [
                r
                for r in sources(search, digest)
                if str(r["source_id"]) == str(args["id"])
            ]
            if len(choices) != 1:
                raise ValueError("No unique local mapping for this edition")
            hit = choices[0]
            path = retrieval.download(cached_manifest(hit), hit, DOWNLOADS)
        else:
            raise ValueError("Unknown retrieval method")
        return {"path": str(path)}
    except subprocess.TimeoutExpired:
        return {"error": "Transfer timed out. Try again later."}
    except subprocess.SubprocessError:
        return {"error": "Transfer failed. Check aria2c and peer availability."}
    except (ValueError, FileExistsError, OSError) as exc:
        return {"error": str(exc)}
    finally:
        CAPACITY.release()
