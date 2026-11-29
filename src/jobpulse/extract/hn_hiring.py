from __future__ import annotations
from jobpulse.extract.base import Extractor


class HNHiringExtractor(Extractor):
    source = "hn_hiring"

    def fetch(self, run_date) -> list[dict]:
        raise NotImplementedError("HN 'Who is hiring' extractor is built on Day 2")

    def count_records(self, pages: list[dict]) -> int:
        return 0
