"""Run one extractor by hand:  python -m jobpulse.extract.cli remoteok --date 2026-11-28"""
from __future__ import annotations
import argparse
import json
from datetime import datetime, timezone

from jobpulse.extract.registry import EXTRACTORS, get_extractor


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("source", choices=sorted(EXTRACTORS))
    p.add_argument("--date", default=datetime.now(timezone.utc).date().isoformat())
    args = p.parse_args()
    print(json.dumps(get_extractor(args.source).run(args.date), indent=2))


if __name__ == "__main__":
    main()
