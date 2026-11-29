"""JobPulse daily DAG.

  extract_adzuna ─┐
  extract_remoteok ├─> check_extract -> stage -> check_staging -> load -> check_load -> refresh_marts
  extract_hn_hiring ┘

Every task is a thin wrapper over a function in jobpulse.pipeline, and the only time input is the
logical date `ds`, so any task can be re-run safely for any date.
"""
from __future__ import annotations
from datetime import timedelta

import pendulum
from airflow.decorators import dag, task

from jobpulse import pipeline
from jobpulse.extract.registry import EXTRACTORS
from jobpulse.utils.alerts import airflow_failure_callback

default_args = {
    "owner": "jobpulse",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=20),
    "on_failure_callback": airflow_failure_callback,
}


@dag(
    dag_id="jobpulse_daily",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,           # no automatic history flood; run `make backfill` when you want past dates
    max_active_runs=1,
    default_args=default_args,
    tags=["jobpulse"],
    doc_md=__doc__,
)
def jobpulse_daily():
    @task
    def extract(source: str, ds=None) -> dict:
        return pipeline.run_extract(source, ds)

    # all_done: run the gate even if a source failed, so the gate (not Airflow) decides if enough data arrived
    @task(trigger_rule="all_done", retries=0)
    def check_extract(ds=None):
        return [vars(r) for r in pipeline.run_extract_checks(ds)]

    @task
    def stage(ds=None):
        return pipeline.run_stage(ds)

    @task(retries=0)
    def check_staging(ds=None):
        return [vars(r) for r in pipeline.run_staging_checks(ds)]

    @task
    def load(ds=None):
        return pipeline.run_load(ds)

    @task(retries=0)
    def check_load(ds=None):
        return [vars(r) for r in pipeline.run_load_checks(ds)]

    @task
    def refresh_marts(ds=None):
        return pipeline.run_marts_summary(ds)  # marts are views: nothing to rebuild, just verify they answer

    extracts = [extract.override(task_id=f"extract_{s}")(s) for s in EXTRACTORS]
    extracts >> check_extract() >> stage() >> check_staging() >> load() >> check_load() >> refresh_marts()


jobpulse_daily()
