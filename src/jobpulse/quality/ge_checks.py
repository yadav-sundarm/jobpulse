"""Optional Great Expectations suite over the staged rows (declarative, reportable validation).

Off unless BOTH are true: `great_expectations` is installed and JOBPULSE_USE_GE=on. This keeps the Airflow image
light and avoids dependency clashes by default; the SQL/Python gates in checks.py always run.
Install (0.18.x API):  add `great_expectations==0.18.22` to requirements.txt and rebuild the image.
"""
from __future__ import annotations
import os

from psycopg2.extras import RealDictCursor

from jobpulse.quality.checks import CheckResult

SOURCES = ["adzuna", "remoteok", "hn_hiring"]


def ge_available() -> bool:
    if os.getenv("JOBPULSE_USE_GE", "off").lower() != "on":
        return False
    try:
        import great_expectations  # noqa: F401
        return True
    except ImportError:
        return False


def ge_staging_checks(conn, run_date) -> list[CheckResult]:
    if not ge_available():
        return []
    import great_expectations as gx
    import pandas as pd

    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("SELECT * FROM staging.postings WHERE run_date = %s", (run_date,))
        rows = cur.fetchall()
    if not rows:
        return [CheckResult("staging", "ge:suite", "fail", 0, "no staged rows to validate")]

    df = pd.DataFrame(rows)
    v = gx.from_pandas(df)
    expectations = {
        "ge:id_not_null": v.expect_column_values_to_not_be_null("source_posting_id"),
        "ge:title_not_null": v.expect_column_values_to_not_be_null("title"),
        "ge:id_unique_per_source": v.expect_compound_columns_to_be_unique(["source", "source_posting_id"]),
        "ge:source_known": v.expect_column_values_to_be_in_set("source", SOURCES),
        "ge:salary_non_negative": v.expect_column_values_to_be_between("salary_min", min_value=0, mostly=1.0),
        "ge:title_length_sane": v.expect_column_value_lengths_to_be_between("title", min_value=2, max_value=300, mostly=0.99),
    }
    out = []
    for name, res in expectations.items():
        ok = bool(res["success"])
        out.append(CheckResult("staging", name, "pass" if ok else "fail",
                               res.get("result", {}).get("unexpected_percent"), "" if ok else str(res.get("result", {}))[:200]))
    return out
