"""Resolve one DOI to a freely accessible PDF through OpenAlex."""

import hashlib
import json
import os
import re
import shutil
import subprocess
import tempfile
import time
from pathlib import Path
from urllib.parse import quote, urlsplit

MAX_PDF = 64 * 1024**2


def normalize(doi: str) -> str:
    value = re.sub(r"^(?:doi:\s*|https?://(?:dx\.)?doi\.org/)", "", doi.strip().lower())
    if not re.fullmatch(r"10\.\d{4,9}/[^\s\x00-\x1f]{1,512}", value) or any(
        p in {".", ".."} for p in value.split("/")
    ):
        raise ValueError("Expected a DOI such as 10.21105/joss.00024")
    return value


def _remaining(deadline: float) -> float:
    delay = deadline - time.monotonic()
    if delay <= 0:
        raise TimeoutError("Paper retrieval timed out")
    return delay


def _fetch(url: str, path: Path, limit: int, deadline: float) -> None:
    for _ in range(5):
        parts = urlsplit(url)
        if (
            parts.scheme != "https"
            or not parts.hostname
            or parts.username is not None
            or parts.port not in (None, 443)
            or not re.fullmatch(r"[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}", parts.hostname)
        ):
            raise ValueError("Expected a public HTTPS URL")
        delay = _remaining(deadline)
        try:
            result = subprocess.run(
                [
                    "curl",
                    "-q",
                    "-gsS",
                    "--proto",
                    "=https",
                    "--max-time",
                    str(round(delay, 3)),
                    "--max-filesize",
                    str(limit),
                    "--output",
                    str(path),
                    "--write-out",
                    "%{http_code} %{redirect_url}",
                    url,
                ],
                check=False,
                capture_output=True,
                timeout=delay,
            )
        except subprocess.TimeoutExpired as e:
            raise TimeoutError("Paper retrieval timed out") from e
        if result.returncode:
            raise OSError(
                f"Fetch failed for {parts.hostname} (curl {result.returncode})"
            )
        status, _, url = result.stdout.decode().partition(" ")
        if status == "200" and path.stat().st_size <= limit:
            return
        if not status.startswith("3") or not url:
            raise OSError(f"{parts.hostname} returned HTTP {status}")
    raise ValueError("Too many redirects")


def _validate(path: Path, deadline: float) -> None:
    with path.open("rb") as f:
        if not f.read(8).startswith(b"%PDF-"):
            raise ValueError("Expected a PDF")
        f.seek(max(0, path.stat().st_size - 4096))
        if not re.search(rb"startxref\s+\d+\s+%%EOF\s*$", f.read()):
            raise ValueError("Incomplete PDF")
    if shutil.which("pdfinfo"):
        try:
            subprocess.run(
                ["pdfinfo", str(path.resolve())],
                check=True,
                timeout=min(10, _remaining(deadline)),
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        except subprocess.SubprocessError as e:
            raise ValueError("PDF did not pass pdfinfo validation") from e


def download(doi: str, folder: str | os.PathLike[str], timeout: int | float = 60) -> Path:
    """Download the first working OpenAlex OA copy, returning its local path."""
    deadline = time.monotonic() + timeout
    doi = normalize(doi)
    folder = Path(folder)
    slug = re.sub(r"[^a-z0-9.-]", "_", doi)[:125]
    target = folder / (
        slug + "-" + hashlib.sha256(doi.encode()).hexdigest()[:12] + ".pdf"
    )
    if target.exists() or target.is_symlink():
        raise FileExistsError(f"Already exists: {target}")
    folder.mkdir(parents=True, exist_ok=True)
    if shutil.disk_usage(folder).free < MAX_PDF + 128 * 1024**2:
        raise OSError("Low disk space")
    with tempfile.TemporaryDirectory(dir=folder) as temp:
        meta = Path(temp) / "metadata"
        _fetch(
            "https://api.openalex.org/works/https://doi.org/"
            + quote(doi, safe="/")
            + "?select=doi,locations",
            meta,
            2 * 1024**2,
            deadline,
        )
        record = json.loads(meta.read_bytes())
        if not isinstance(record, dict) or normalize(record.get("doi") or "") != doi:
            raise ValueError("OpenAlex DOI mismatch")
        urls = dict.fromkeys(
            l["pdf_url"]
            for l in record.get("locations") or []
            if isinstance(l, dict)
            and l.get("is_oa") is True
            and isinstance(l.get("pdf_url"), str)
            and l["pdf_url"].startswith("https://")
        )
        if not urls:
            raise ValueError(f"No open PDF location in OpenAlex for {doi}")
        problem = ""
        for url in list(urls)[:4]:
            pdf = Path(temp) / "paper"
            pdf.unlink(missing_ok=True)
            try:
                _fetch(url, pdf, MAX_PDF, deadline)
                _validate(pdf, deadline)
            except (OSError, ValueError) as exc:
                problem = str(exc)
                continue
            pdf.chmod(0o600)
            os.link(pdf, target)
            return target
        raise OSError(f"No usable open PDF for {doi}. Last error: {problem}")
