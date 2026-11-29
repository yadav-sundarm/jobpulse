from __future__ import annotations
from datetime import datetime

from jobpulse.extract.base import Extractor
from jobpulse.extract.http import RateLimiter, get_json
from jobpulse.utils.config import load_yaml
from jobpulse.utils.dates import to_date

_DEFAULT_SEARCH = "https://hn.algolia.com/api/v1/search_by_date"
_DEFAULT_ITEMS = "https://hn.algolia.com/api/v1/items"


class HNHiringExtractor(Extractor):
    """Hacker News monthly 'Ask HN: Who is hiring?' thread (via the public Algolia API).

    Each top-level comment is one free-text job posting, conventionally starting with
    'Company | Role | Location | ...'. We keep only top-level comments (replies are discussion).
    Unlike the other sources this one can serve past dates: we pick the newest thread
    created on or before run_date.
    """

    source = "hn_hiring"
    supports_history = True

    def fetch(self, run_date) -> list[dict]:
        cfg = load_yaml("sources.yml").get("hn_hiring", {})
        limiter = RateLimiter(cfg.get("rate_limit_per_minute", 30), sleep=self.sleep)
        search_url = cfg.get("search_url", _DEFAULT_SEARCH)
        items_url = cfg.get("items_url", _DEFAULT_ITEMS)
        day = to_date(run_date)

        found = get_json(
            self.session, search_url, limiter=limiter, sleep=self.sleep,
            params={"query": "Ask HN: Who is hiring?", "tags": "story,author_whoishiring", "hitsPerPage": 50},
        )
        threads = [
            h for h in found.get("hits", [])
            if (h.get("title") or "").lower().startswith("ask hn: who is hiring")
            and _created(h).date() <= day
        ]
        if not threads:
            raise ValueError(f"No 'Who is hiring' thread found on or before {day}")
        thread = max(threads, key=_created)

        tree = get_json(self.session, f"{items_url}/{thread['objectID']}",
                        limiter=limiter, sleep=self.sleep, timeout=90)
        comments = [
            {"id": c.get("id"), "author": c.get("author"), "text": c.get("text"),
             "created_at": c.get("created_at")}
            for c in tree.get("children", []) if c.get("text")
        ]
        story = {"id": thread["objectID"], "title": thread.get("title"), "created_at": thread.get("created_at")}
        return [{"story": story, "comments": comments}]

    def count_records(self, pages: list[dict]) -> int:
        return sum(len(p["comments"]) for p in pages)


def _created(hit: dict) -> datetime:
    return datetime.fromisoformat(hit["created_at"].replace("Z", "+00:00"))
