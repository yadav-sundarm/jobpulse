"""Backfill a date range.

  python3 scripts/backfill.py --start 2026-11-01 --end 2026-11-07            # through Airflow (UI shows each run)
  python3 scripts/backfill.py --start 2026-11-01 --end 2026-11-07 --no-airflow  # plain loop, no Airflow

Honest limits: RemoteOK and Adzuna only serve *current* listings, so for past dates they are not re-fetched;
their stored raw files are re-processed if they exist. HN threads are historical, so HN backfills fully.
(This script runs on your host and calls docker compose.)
"""
import argparse
import subprocess
from datetime import date, timedelta


def daterange(start: date, end: date):
    d = start
    while d <= end:
        yield d
        d += timedelta(days=1)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--start", required=True)
    p.add_argument("--end", required=True)
    p.add_argument("--no-airflow", action="store_true")
    a = p.parse_args()
    if a.no_airflow:
        for d in daterange(date.fromisoformat(a.start), date.fromisoformat(a.end)):
            print(f"== {d}")
            subprocess.run(["docker", "compose", "exec", "-T", "airflow-scheduler",
                            "python", "-m", "jobpulse.pipeline", "--date", d.isoformat()], check=True)
    else:
        subprocess.run(["docker", "compose", "exec", "airflow-scheduler", "airflow", "dags", "backfill",
                        "-s", a.start, "-e", a.end, "--reset-dagruns", "-y", "jobpulse_daily"], check=True)
