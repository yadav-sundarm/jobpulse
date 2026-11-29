from __future__ import annotations
import json
import os
import time
from abc import ABC, abstractmethod
from datetime import date, datetime, timezone
from pathlib import Path

import requests

from jobpulse.utils.config import data_dir
from jobpulse.utils.dates import to_date
from jobpulse.utils.logging import get_logger

log = get_logger(__name__)


class Extractor(ABC):
    """Every source implements fetch() and count_records(); raw-file handling is shared.

    Raw layout:  data/raw/<source>/<run_date>/page_001.json ... + _manifest.json
    Re-running a date replaces that date's files (idempotent), and only after the
    new fetch fully succeeded, so a failed run never destroys good raw data.
    """

    source: str  # e.g. "adzuna"
    # True if the source can return data for a past date (HN threads can; "current listings" APIs cannot)
    supports_history: bool = False

    def __init__(self, session: requests.Session | None = None, sleep=time.sleep):
        self.session = session or requests.Session()
        self.sleep = sleep

    def raw_path(self, run_date: str | date) -> Path:
        """Where this source's raw files for a date live (does not create anything)."""
        return data_dir() / "raw" / self.source / to_date(run_date).isoformat()

    def raw_dir(self, run_date: str | date) -> Path:
        path = self.raw_path(run_date)
        path.mkdir(parents=True, exist_ok=True)
        return path

    @abstractmethod
    def fetch(self, run_date: str | date) -> list[dict]:
        """Return a list of raw page payloads (JSON-serializable), untouched."""

    @abstractmethod
    def count_records(self, pages: list[dict]) -> int:
        """Number of postings across the pages (used in the manifest and quality checks)."""

    def run(self, run_date: str | date) -> dict:
        pages = self.fetch(run_date)  # may raise: nothing on disk is touched yet
        out = self.raw_dir(run_date)
        for old in out.glob("page_*.json"):
            old.unlink()
        for i, page in enumerate(pages, start=1):
            self._write_json(out / f"page_{i:03d}.json", page)
        records = self.count_records(pages)
        manifest = {
            "source": self.source,
            "run_date": to_date(run_date).isoformat(),
            "pages": len(pages),
            "records": records,
            "fetched_at": datetime.now(timezone.utc).isoformat(),
        }
        self._write_json(out / "_manifest.json", manifest)
        log.info("extract complete", extra=manifest)
        return {**manifest, "raw_dir": str(out)}

    @staticmethod
    def _write_json(path: Path, payload) -> None:
        tmp = path.with_suffix(path.suffix + ".tmp")
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False)
        os.replace(tmp, path)  # atomic: readers never see a half-written file
