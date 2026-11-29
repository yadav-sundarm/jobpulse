"""Pipeline steps as plain functions. The Airflow DAG calls these; so does the CLI:

    python -m jobpulse.pipeline --date 2026-11-29                 # everything, in-process (no Airflow)
    python -m jobpulse.pipeline --date 2026-11-29 --steps stage,load,checks
"""
from __future__ import annotations
import argparse
import json
from datetime import datetime, timezone

from jobpulse.extract.errors import MissingCredentialsError
from jobpulse.extract.registry import EXTRACTORS, get_extractor
from jobpulse.load.staging import load_staging
from jobpulse.load.warehouse import load_run
from jobpulse.quality import checks
from jobpulse.transform.parse import PARSERS, read_raw_pages
from jobpulse.utils.dates import to_date
from jobpulse.utils.db import get_conn
from jobpulse.utils.logging import get_logger

log = get_logger(__name__)


def run_extract(source: str, run_date) -> dict:
    ex = get_extractor(source)
    age_days = (datetime.now(timezone.utc).date() - to_date(run_date)).days
    if not ex.supports_history and age_days > 1:
        # These APIs only return *current* listings: fetching now and labelling it as an old date would
        # corrupt first_seen. Reuse raw files if we already have them, otherwise skip.
        manifest = ex.raw_path(run_date) / "_manifest.json"
        if manifest.exists():
            return {**json.loads(manifest.read_text()), "reused": True}
        return _skipped(source, run_date, "source has no historical API and no stored raw data for this date")
    try:
        return ex.run(run_date)
    except (MissingCredentialsError, NotImplementedError) as exc:
        return _skipped(source, run_date, str(exc))


def _skipped(source, run_date, reason) -> dict:
    log.warning("extract skipped", extra={"source": source, "run_date": str(run_date), "reason": reason})
    return {"source": source, "run_date": str(run_date), "skipped": True, "reason": reason}


def run_extract_checks(run_date) -> list:
    results = checks.extract_checks(run_date)
    with get_conn() as conn:
        return checks.record_and_enforce(conn, run_date, "extract", results)


def run_stage(run_date) -> list[dict]:
    stats = []
    with get_conn() as conn:
        for source in EXTRACTORS:
            if not (get_extractor(source).raw_path(run_date) / "_manifest.json").exists():
                continue
            rows, rejects = PARSERS[source](read_raw_pages(source, run_date), run_date)
            stats.append(load_staging(conn, to_date(run_date), source, rows, rejects))
    return stats


def run_staging_checks(run_date) -> list:
    with get_conn() as conn:
        return checks.record_and_enforce(conn, run_date, "staging", checks.staging_checks(conn, run_date))


def run_load(run_date) -> dict:
    with get_conn() as conn:  # one transaction: all-or-nothing
        return load_run(conn, run_date)


def run_load_checks(run_date) -> list:
    with get_conn() as conn:
        return checks.record_and_enforce(conn, run_date, "load", checks.load_checks(conn, run_date))


def run_marts_summary(run_date) -> dict:
    """Marts are plain views, so there is nothing to rebuild; this proves they still answer and logs sizes."""
    out = {}
    with get_conn() as conn, conn.cursor() as cur:
        for view in ("skill_demand_daily", "salary_by_city_role", "top_companies",
                     "remote_share_weekly", "postings_per_day_by_source"):
            cur.execute(f"SELECT count(*) FROM marts.{view}")
            out[view] = cur.fetchone()[0]
    log.info("marts summary", extra={"run_date": str(run_date), **out})
    return out


STEPS = ["extract", "extract_checks", "stage", "staging_checks", "load", "load_checks"]


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--date", default=datetime.now(timezone.utc).date().isoformat())
    p.add_argument("--steps", default=",".join(STEPS), help=f"comma list from: {', '.join(STEPS)}")
    p.add_argument("--sources", default=",".join(EXTRACTORS))
    a = p.parse_args()
    steps = a.steps.split(",")
    out: dict = {}
    if "extract" in steps:
        out["extract"] = [run_extract(s, a.date) for s in a.sources.split(",")]
    if "extract_checks" in steps:
        out["extract_checks"] = [vars(r) for r in run_extract_checks(a.date)]
    if "stage" in steps:
        out["stage"] = run_stage(a.date)
    if "staging_checks" in steps:
        out["staging_checks"] = [vars(r) for r in run_staging_checks(a.date)]
    if "load" in steps:
        out["load"] = run_load(a.date)
    if "load_checks" in steps:
        out["load_checks"] = [vars(r) for r in run_load_checks(a.date)]
    print(json.dumps(out, indent=2, default=str))


if __name__ == "__main__":
    main()
