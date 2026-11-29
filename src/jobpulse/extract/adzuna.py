from __future__ import annotations
import os

from jobpulse.extract.base import Extractor
from jobpulse.extract.errors import MissingCredentialsError
from jobpulse.extract.http import RateLimiter, get_json
from jobpulse.utils.config import load_yaml


class AdzunaExtractor(Extractor):
    """Adzuna search API: for each configured search term, page through recent postings.

    Uses max_days_old (default 2) so each daily run overlaps the previous one by a day;
    the warehouse upsert makes that overlap harmless and protects against missed runs.
    """

    source = "adzuna"

    def _credentials(self) -> tuple[str, str]:
        app_id, app_key = os.getenv("ADZUNA_APP_ID", ""), os.getenv("ADZUNA_APP_KEY", "")
        if not app_id or not app_key:
            raise MissingCredentialsError("ADZUNA_APP_ID / ADZUNA_APP_KEY are not set in .env")
        return app_id, app_key

    def fetch(self, run_date) -> list[dict]:
        cfg = load_yaml("sources.yml")["adzuna"]
        app_id, app_key = self._credentials()
        country = os.getenv("ADZUNA_COUNTRY", "in")
        per_page = int(cfg.get("results_per_page", 50))
        max_pages = int(cfg.get("max_pages", 10))
        limiter = RateLimiter(cfg.get("rate_limit_per_minute", 20), sleep=self.sleep)

        pages: list[dict] = []
        for term in cfg["search_terms"]:
            for page in range(1, max_pages + 1):
                params = {
                    "app_id": app_id, "app_key": app_key,
                    "results_per_page": per_page, "what": term,
                    "sort_by": "date", "max_days_old": cfg.get("max_days_old", 2),
                    "content-type": "application/json",
                }
                url = f"{cfg['base_url']}/{country}/search/{page}"
                resp = get_json(self.session, url, params=params, limiter=limiter, sleep=self.sleep)
                results = resp.get("results", [])
                if not results:
                    break
                pages.append({"search_term": term, "country": country, "page": page, "response": resp})
                if page * per_page >= int(resp.get("count", 0)):
                    break
        return pages

    def count_records(self, pages: list[dict]) -> int:
        return sum(len(p["response"].get("results", [])) for p in pages)
