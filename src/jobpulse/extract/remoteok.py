from __future__ import annotations
import os

from jobpulse.extract.base import Extractor
from jobpulse.extract.http import RateLimiter, get_json
from jobpulse.utils.config import load_yaml


class RemoteOKExtractor(Extractor):
    """RemoteOK public JSON feed. One request returns all current listings.

    The first array element is a legal/attribution notice, not a posting. It is kept in
    the raw file on purpose (attribution is required); the parser skips it later.
    Terms: send a descriptive User-Agent and link back to RemoteOK when showing the data.
    """

    source = "remoteok"

    def fetch(self, run_date) -> list[dict]:
        cfg = load_yaml("sources.yml")["remoteok"]
        limiter = RateLimiter(cfg.get("rate_limit_per_minute", 6), sleep=self.sleep)
        headers = {"User-Agent": os.getenv("REMOTEOK_USER_AGENT", "jobpulse-portfolio-project")}
        data = get_json(self.session, cfg["url"], headers=headers, limiter=limiter, sleep=self.sleep)
        if not isinstance(data, list):
            raise ValueError(f"Unexpected RemoteOK payload type: {type(data).__name__}")
        return [{"fetched_for": str(run_date), "items": data}]

    def count_records(self, pages: list[dict]) -> int:
        return sum(1 for p in pages for item in p["items"] if isinstance(item, dict) and "id" in item)
