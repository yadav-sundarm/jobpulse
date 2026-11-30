"""End-to-end against a real Postgres (a throwaway database named jobpulse_test).
Skipped automatically if Postgres is unreachable. Uses the POSTGRES_* env vars."""
import os
from pathlib import Path

import psycopg2
import pytest

from jobpulse import pipeline
from jobpulse.extract.adzuna import AdzunaExtractor
from jobpulse.extract.remoteok import RemoteOKExtractor
from jobpulse.quality import checks
from tests.fakes import FakeResponse, FakeSession
from tests.samples import *  # noqa: F401,F403

DAY1, DAY2 = "2026-11-29", "2026-11-30"
SQL_DIR = Path(os.getenv("JOBPULSE_SQL_DIR", Path(__file__).resolve().parents[1] / "sql"))


def _connect(dbname):
    return psycopg2.connect(dbname=dbname, host=os.getenv("POSTGRES_HOST", "localhost"),
                            port=os.getenv("POSTGRES_PORT", "5432"), user=os.environ["POSTGRES_USER"],
                            password=os.environ["POSTGRES_PASSWORD"], connect_timeout=3)


@pytest.fixture(scope="module")
def db(tmp_path_factory):
    try:
        admin = _connect("postgres")
    except (KeyError, psycopg2.OperationalError) as exc:
        pytest.skip(f"Postgres not reachable: {exc}")
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute("DROP DATABASE IF EXISTS jobpulse_test")
        cur.execute("CREATE DATABASE jobpulse_test")
    conn = _connect("jobpulse_test")
    with conn, conn.cursor() as cur:
        for f in sorted(SQL_DIR.glob("*.sql")):
            cur.execute(f.read_text())
    mp = pytest.MonkeyPatch()
    mp.setenv("POSTGRES_DB", "jobpulse_test")
    mp.setenv("JOBPULSE_DATA_DIR", str(tmp_path_factory.mktemp("data")))
    mp.setenv("JOBPULSE_MIN_SOURCES", "2")
    mp.setenv("ADZUNA_APP_ID", "id"); mp.setenv("ADZUNA_APP_KEY", "key"); mp.setenv("ADZUNA_COUNTRY", "in")
    yield conn
    mp.undo()
    conn.close()
    with admin.cursor() as cur:
        cur.execute("DROP DATABASE IF EXISTS jobpulse_test")
    admin.close()


def q(conn, sql, params=()):
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall()


def fetch_raw(day):
    """Write raw files via the real extractors, fed by fake HTTP responses."""
    nosleep = lambda _: None  # noqa: E731
    RemoteOKExtractor(session=FakeSession([FakeResponse(remoteok_page(REMOTEOK_SALES, REMOTEOK_PYTHON)["items"])]),
                      sleep=nosleep).run(day)
    AdzunaExtractor(session=FakeSession([FakeResponse(
        {"count": 3, "results": [ADZUNA_LARAVEL, ADZUNA_PYTHON_DUP, ADZUNA_MUMBAI]})]), sleep=nosleep).run(day)


def run_all(day):
    fetch_raw(day)
    pipeline.run_extract_checks(day)
    stage = pipeline.run_stage(day)
    pipeline.run_staging_checks(day)
    load = pipeline.run_load(day)
    pipeline.run_load_checks(day)
    return stage, load


def test_first_run_loads_everything_correctly(db):
    stage, load = run_all(DAY1)
    assert {s["source"]: s["rows"] for s in stage} == {"remoteok": 2, "adzuna": 3}
    assert load["records"] == 5 and load["inserted"] == 5 and load["updated"] == 0

    rows = {r[0]: r for r in q(db, """SELECT source_posting_id, is_tech, is_duplicate, salary_min_usd, salary_max_usd,
                                       seniority, first_seen_date_key, last_seen_date_key FROM dw.fact_postings""")}
    assert rows["1138257"][1] is False                         # RemoteOK sales ad: not tech
    assert rows["5982634658"][3:5] == (3540, 6490)             # Laravel salary converted INR -> USD
    assert rows["2000001"][5] == "senior"
    assert rows["2000001"][2] is False and rows["7000001"][2] is True   # same job on 2 sources: richest kept
    assert rows["5982634658"][6] == rows["5982634658"][7] == 20261129

    skills = {s for (s,) in q(db, """SELECT s.skill_name FROM dw.bridge_posting_skill b
        JOIN dw.dim_skill s USING (skill_key) JOIN dw.fact_postings f USING (posting_key)
        WHERE f.source_posting_id = '5982634658'""")}
    assert {"php", "laravel"} <= skills

    fuzzy = q(db, """SELECT s.skill_name, b.extraction_method FROM dw.bridge_posting_skill b
        JOIN dw.dim_skill s USING (skill_key) JOIN dw.fact_postings f USING (posting_key)
        WHERE f.source_posting_id = '7000002' AND b.extraction_method = 'fuzzy'""")
    assert fuzzy == [("postgresql", "fuzzy")]
    assert q(db, "SELECT candidate_text, occurrences FROM dw.skill_candidates") == [("snowplow", 2)]  # 2 postings

    mumbai = q(db, """SELECT l.city, l.state, l.country FROM dw.fact_postings f
                      JOIN dw.dim_location l USING (location_key) WHERE f.source_posting_id = '7000002'""")
    assert mumbai == [("Mumbai", "Maharashtra", "India")]
    assert q(db, "SELECT count(*) FROM dw.dim_company WHERE company_norm = 'acme'") == [(1,)]  # Inc / Pvt. Ltd. merged


def test_rerunning_the_same_day_creates_no_duplicates(db):
    before = q(db, "SELECT count(*) FROM dw.fact_postings")[0][0]
    bridge_before = q(db, "SELECT count(*) FROM dw.bridge_posting_skill")[0][0]
    for _ in range(2):
        _, load = run_all(DAY1)
    assert load["inserted"] == 0 and load["updated"] == 5
    assert q(db, "SELECT count(*) FROM dw.fact_postings") == [(before,)]
    assert q(db, "SELECT count(*) FROM dw.bridge_posting_skill") == [(bridge_before,)]
    assert q(db, "SELECT count(*) FROM (SELECT 1 FROM dw.fact_postings GROUP BY source_key, source_posting_id "
                 "HAVING count(*) > 1) t") == [(0,)]
    # review-queue counts are derived from links, so re-runs must not inflate them
    assert q(db, "SELECT candidate_text, occurrences FROM marts.skill_candidates_review") == [("snowplow", 2)]


def test_next_day_extends_last_seen_and_keeps_first_seen(db):
    _, load = run_all(DAY2)
    assert load["inserted"] == 0
    assert q(db, "SELECT first_seen_date_key, last_seen_date_key FROM dw.fact_postings "
                 "WHERE source_posting_id = '5982634658'") == [(20261129, 20261130)]


def test_out_of_order_backfill_moves_first_seen_earlier_only(db):
    run_all("2026-11-27")
    assert q(db, "SELECT first_seen_date_key, last_seen_date_key FROM dw.fact_postings "
                 "WHERE source_posting_id = '5982634658'") == [(20261127, 20261130)]


def test_marts_views_exclude_non_tech_and_duplicates(db):
    top = dict(q(db, "SELECT skill_name, max(postings) FROM marts.skill_demand_daily GROUP BY skill_name"))
    assert top["python"] == 1                                  # the duplicate Python ad is not double counted
    assert "laravel" in top
    by_source = {r[0]: r[1] for r in q(db, "SELECT skill_name, sum(postings) FROM marts.skill_demand_by_source GROUP BY 1")}
    assert by_source["python"] == 1 and by_source["laravel"] == 1      # distinct postings, duplicates excluded
    assert ("Convertros",) not in q(db, "SELECT company_display FROM marts.top_companies")
    # small groups (< 3 postings) are hidden from the salary views, but they must still answer
    assert q(db, "SELECT count(*) FROM marts.salary_by_city_role") == [(0,)]
    assert q(db, "SELECT count(*) FROM marts.salary_by_market_seniority") == [(0,)]
    cov = {r[0]: r[1:] for r in q(db, "SELECT source_name, postings, with_salary FROM marts.salary_coverage")}
    assert cov["adzuna"] == (2, 2) and cov["remoteok"] == (1, 1)
    assert q(db, "SELECT count(*) FROM marts.pipeline_health WHERE status = 'fail'") == [(0,)]


def test_quality_results_are_recorded_for_all_three_stages(db):
    stages = {s for (s,) in q(db, "SELECT DISTINCT stage FROM dw.quality_results WHERE run_date = %s", (DAY1,))}
    assert stages == {"extract", "staging", "load"}


def test_quality_gate_fails_loudly(db):
    bad = [checks.CheckResult("load", "synthetic_failure", "fail", 1, "boom")]
    with pytest.raises(checks.QualityGateError, match="synthetic_failure"):
        checks.record_and_enforce(db, DAY1, "synthetic", bad)
    assert q(db, "SELECT status FROM dw.quality_results WHERE stage = 'synthetic'") == [("fail",)]


def test_gate_fails_when_too_few_sources_produced_data(db, tmp_path, monkeypatch):
    monkeypatch.setenv("JOBPULSE_DATA_DIR", str(tmp_path))     # empty data dir: no raw files at all
    fails = [r for r in checks.extract_checks("2026-12-01") if r.status == "fail"]
    assert [r.name for r in fails] == ["min_sources_succeeded"]
