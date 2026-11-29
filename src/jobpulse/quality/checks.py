"""Data-quality gates. Every check is recorded in dw.quality_results; any 'fail' stops the pipeline."""
from __future__ import annotations
import json
import os
from dataclasses import dataclass
from datetime import timedelta

from jobpulse.extract.registry import EXTRACTORS
from jobpulse.utils.config import data_dir
from jobpulse.utils.dates import date_key, to_date
from jobpulse.utils.logging import get_logger

log = get_logger(__name__)

# Share of unparseable rows tolerated per source before the run fails.
REJECT_RATE_LIMIT = {"default": 0.05, "hn_hiring": 0.30}  # HN is free text; many comments are not postings


class QualityGateError(RuntimeError):
    pass


@dataclass
class CheckResult:
    stage: str
    name: str
    status: str            # pass | warn | fail
    observed: float | None = None
    details: str = ""


def _manifest(source: str, run_date) -> dict | None:
    path = data_dir() / "raw" / source / to_date(run_date).isoformat() / "_manifest.json"
    return json.loads(path.read_text()) if path.exists() else None


def _history(source: str, run_date, n: int = 7) -> list[int]:
    base = data_dir() / "raw" / source
    if not base.exists():
        return []
    out = []
    for d in sorted((p for p in base.iterdir() if p.is_dir() and p.name < to_date(run_date).isoformat()), reverse=True):
        m = d / "_manifest.json"
        if m.exists():
            out.append(json.loads(m.read_text())["records"])
        if len(out) == n:
            break
    return out


def extract_checks(run_date) -> list[CheckResult]:
    results, ok_sources = [], 0
    for source in EXTRACTORS:
        m = _manifest(source, run_date)
        if m is None:
            results.append(CheckResult("extract", f"{source}:raw_present", "warn", 0, "no raw data (skipped or failed)"))
            continue
        ok_sources += 1
        results.append(CheckResult("extract", f"{source}:records_nonzero", "pass" if m["records"] > 0 else "fail",
                                   m["records"], f"{m['records']} records"))
        hist = _history(source, run_date)
        if len(hist) >= 3 and m["records"] > 0:
            avg = sum(hist) / len(hist)
            ratio = m["records"] / avg if avg else 1.0
            status = "fail" if ratio < 0.5 else ("warn" if ratio > 1.5 else "pass")
            results.append(CheckResult("extract", f"{source}:volume_vs_7d_avg", status, round(ratio, 3),
                                       f"{m['records']} vs avg {avg:.0f} of last {len(hist)} runs"))
    min_sources = int(os.getenv("JOBPULSE_MIN_SOURCES", "2"))
    results.append(CheckResult("extract", "min_sources_succeeded", "pass" if ok_sources >= min_sources else "fail",
                               ok_sources, f"{ok_sources} source(s) produced data, need >= {min_sources}"))
    return results


def staging_checks(conn, run_date) -> list[CheckResult]:
    results = []
    with conn.cursor() as cur:
        for source in EXTRACTORS:
            if _manifest(source, run_date) is None:
                continue
            cur.execute("SELECT count(*) FROM staging.postings WHERE run_date=%s AND source=%s", (run_date, source))
            rows = cur.fetchone()[0]
            cur.execute("SELECT count(*) FROM staging.rejects WHERE run_date=%s AND source=%s", (run_date, source))
            rejects = cur.fetchone()[0]
            results.append(CheckResult("staging", f"{source}:rows_loaded", "pass" if rows > 0 else "fail", rows))
            rate = rejects / (rows + rejects) if rows + rejects else 0.0
            limit = REJECT_RATE_LIMIT.get(source, REJECT_RATE_LIMIT["default"])
            results.append(CheckResult("staging", f"{source}:reject_rate", "pass" if rate <= limit else "fail",
                                       round(rate, 4), f"{rejects} rejected of {rows + rejects}, limit {limit:.0%}"))
        cur.execute("SELECT count(*) FROM staging.postings WHERE run_date=%s AND "
                    "(title IS NULL OR title = '' OR source_posting_id IS NULL)", (run_date,))
        n = cur.fetchone()[0]
        results.append(CheckResult("staging", "required_fields_non_null", "pass" if n == 0 else "fail", n))
    from jobpulse.quality.ge_checks import ge_staging_checks  # optional Great Expectations suite
    return results + ge_staging_checks(conn, run_date)


def load_checks(conn, run_date) -> list[CheckResult]:
    run_date = to_date(run_date)
    dkey, future_key = date_key(run_date), date_key(run_date + timedelta(days=2))
    prev_key = date_key(run_date - timedelta(days=1))
    results = []

    def scalar(sql, params=()):
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchone()[0]

    def zero_check(name, sql, params=(), level="fail", detail=""):
        n = scalar(sql, params)
        results.append(CheckResult("load", name, "pass" if n == 0 else level, n, detail if n else ""))

    # "Active on run_date" = seen on or before it and still seen on or after it. This (rather than
    # last_seen == run_date) keeps the check correct when an older date is backfilled out of order.
    active_sql = "first_seen_date_key <= %s AND last_seen_date_key >= %s"
    loaded = scalar(f"SELECT count(*) FROM dw.fact_postings WHERE {active_sql}", (dkey, dkey))
    results.append(CheckResult("load", "active_postings_on_run_date", "pass" if loaded > 0 else "fail", loaded))
    zero_check("no_duplicate_source_ids",
               "SELECT count(*) FROM (SELECT 1 FROM dw.fact_postings GROUP BY source_key, source_posting_id HAVING count(*) > 1) t")
    zero_check("first_seen_not_after_last_seen",
               "SELECT count(*) FROM dw.fact_postings WHERE first_seen_date_key > last_seen_date_key")
    zero_check("salary_min_not_above_max",
               "SELECT count(*) FROM dw.fact_postings WHERE salary_min_usd > salary_max_usd")
    zero_check("posted_date_not_in_future",
               "SELECT count(*) FROM dw.fact_postings WHERE posted_date_key > %s", (future_key,),
               detail="posted date more than 2 days after run date")
    zero_check("fact_company_fk_valid",
               "SELECT count(*) FROM dw.fact_postings f LEFT JOIN dw.dim_company c USING (company_key) "
               "WHERE f.company_key IS NOT NULL AND c.company_key IS NULL")

    today = scalar(f"SELECT count(*) FROM dw.fact_postings WHERE {active_sql} AND NOT is_duplicate", (dkey, dkey))
    prev = scalar(f"SELECT count(*) FROM dw.fact_postings WHERE {active_sql} AND NOT is_duplicate", (prev_key, prev_key))
    if prev >= 20:
        status = "pass" if today >= 0.5 * prev else "fail"
        results.append(CheckResult("load", "active_postings_not_collapsing", status, today, f"{today} today vs {prev} yesterday"))

    tech = scalar(f"SELECT count(*) FROM dw.fact_postings WHERE {active_sql} AND is_tech AND NOT is_duplicate", (dkey, dkey))
    if tech:
        with_skill = scalar(
            "SELECT count(*) FROM dw.fact_postings f WHERE f.first_seen_date_key <= %s AND f.last_seen_date_key >= %s "
            "AND f.is_tech AND NOT f.is_duplicate "
            "AND EXISTS (SELECT 1 FROM dw.bridge_posting_skill b WHERE b.posting_key = f.posting_key)", (dkey, dkey))
        cov = with_skill / tech
        results.append(CheckResult("load", "tech_postings_with_skills", "pass" if cov >= 0.3 else "warn",
                                   round(cov, 3), f"{with_skill}/{tech} tech postings have >=1 skill (want >= 30%)"))
    return results


def record_and_enforce(conn, run_date, stage: str, results: list[CheckResult]) -> list[CheckResult]:
    run_date = to_date(run_date)
    with conn.cursor() as cur:
        cur.execute("DELETE FROM dw.quality_results WHERE run_date=%s AND stage=%s", (run_date, stage))
        for r in results:
            cur.execute("INSERT INTO dw.quality_results (run_date, stage, check_name, status, observed, details) "
                        "VALUES (%s,%s,%s,%s,%s,%s)", (run_date, stage, r.name, r.status, r.observed, r.details))
    conn.commit()
    failed = [r for r in results if r.status == "fail"]
    for r in results:
        log.info("quality check", extra={"stage": r.stage, "check": r.name, "status": r.status, "observed": r.observed})
    if failed:
        raise QualityGateError(f"{len(failed)} {stage} check(s) failed: " +
                               "; ".join(f"{r.name} ({r.details or r.observed})" for r in failed))
    return results
