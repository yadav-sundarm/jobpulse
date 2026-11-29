"""Backfill a date range by triggering the DAG once per day (wired up on Day 4)."""
import argparse
import subprocess

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--start", required=True)
    p.add_argument("--end", required=True)
    a = p.parse_args()
    subprocess.run(
        ["docker", "compose", "exec", "airflow-scheduler",
         "airflow", "dags", "backfill", "-s", a.start, "-e", a.end, "jobpulse_daily"],
        check=True,
    )
