"""Extend dw.dim_date beyond the range seeded at DB init. Idempotent.

Usage: python scripts/seed_dim_date.py --end 2035-12-31
"""
import argparse
from dotenv import load_dotenv
from jobpulse.utils.db import get_conn

SQL = """
INSERT INTO dw.dim_date
SELECT to_char(d, 'YYYYMMDD')::INT, d::DATE,
       EXTRACT(YEAR FROM d)::INT, EXTRACT(MONTH FROM d)::INT, EXTRACT(DAY FROM d)::INT,
       EXTRACT(WEEK FROM d)::INT, EXTRACT(ISODOW FROM d)::INT, EXTRACT(ISODOW FROM d) IN (6, 7)
FROM generate_series(%s::DATE, %s::DATE, INTERVAL '1 day') AS g(d)
ON CONFLICT (date_key) DO NOTHING;
"""

if __name__ == "__main__":
    load_dotenv()
    p = argparse.ArgumentParser()
    p.add_argument("--start", default="2024-01-01")
    p.add_argument("--end", default="2035-12-31")
    a = p.parse_args()
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(SQL, (a.start, a.end))
        print(f"dim_date ensured for {a.start} .. {a.end}")
