"""JobPulse daily DAG: skeleton. Tasks are placeholders until each stage is built."""
from __future__ import annotations
from datetime import timedelta

import pendulum
from airflow.decorators import dag, task

from jobpulse.extract.errors import MissingCredentialsError
from jobpulse.extract.registry import get_extractor
from jobpulse.utils.logging import get_logger

log = get_logger("jobpulse.dag")

default_args = {
    "owner": "jobpulse",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
}


@dag(
    dag_id="jobpulse_daily",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,           # flip to True when backfills are wired up (Day 4)
    max_active_runs=1,
    default_args=default_args,
    tags=["jobpulse"],
)
def jobpulse_daily():
    @task
    def extract(source: str, ds=None) -> dict:
        try:
            return get_extractor(source).run(ds)
        except (MissingCredentialsError, NotImplementedError) as exc:
            # Not configured / not built yet: skip loudly instead of failing the whole DAG.
            log.warning("extract skipped", extra={"source": source, "run_date": ds, "reason": str(exc)})
            return {"source": source, "run_date": ds, "skipped": True, "reason": str(exc)}

    @task
    def stage(extracts: list[dict], ds=None):
        log.info("TODO stage", extra={"run_date": ds})

    @task
    def transform_and_load(ds=None):
        log.info("TODO transform + load", extra={"run_date": ds})

    @task
    def quality_checks(ds=None):
        log.info("TODO quality checks", extra={"run_date": ds})

    @task
    def refresh_marts(ds=None):
        log.info("marts are plain views; nothing to refresh yet", extra={"run_date": ds})

    extracts = [extract.override(task_id=f"extract_{s}")(s) for s in ("adzuna", "remoteok", "hn_hiring")]
    stage(extracts) >> transform_and_load() >> quality_checks() >> refresh_marts()


jobpulse_daily()
