from __future__ import annotations
from jobpulse.extract.adzuna import AdzunaExtractor
from jobpulse.extract.base import Extractor
from jobpulse.extract.hn_hiring import HNHiringExtractor
from jobpulse.extract.remoteok import RemoteOKExtractor

EXTRACTORS: dict[str, type[Extractor]] = {
    "adzuna": AdzunaExtractor,
    "remoteok": RemoteOKExtractor,
    "hn_hiring": HNHiringExtractor,
}


def get_extractor(name: str, **kwargs) -> Extractor:
    try:
        return EXTRACTORS[name](**kwargs)
    except KeyError:
        raise ValueError(f"Unknown source '{name}'. Known: {sorted(EXTRACTORS)}") from None
