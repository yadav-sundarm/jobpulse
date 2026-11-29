"""Load parsed rows into the staging schema (delete-and-reload per run date + source => idempotent)."""
from __future__ import annotations
from psycopg2.extras import Json, execute_values

_COLS = ["run_date", "source", "source_posting_id", "title", "company", "location_raw", "description",
         "salary_min", "salary_max", "salary_currency", "salary_period", "salary_is_estimated",
         "posted_at", "url", "tags", "fetched_at"]


def load_staging(conn, run_date, source: str, rows: list[dict], rejects: list[dict]) -> dict:
    with conn.cursor() as cur:
        cur.execute("DELETE FROM staging.postings WHERE run_date = %s AND source = %s", (run_date, source))
        cur.execute("DELETE FROM staging.rejects  WHERE run_date = %s AND source = %s", (run_date, source))
        if rows:
            values = [tuple(Json(r[c]) if c == "tags" else r[c] for c in _COLS) for r in rows]
            execute_values(cur, f"INSERT INTO staging.postings ({', '.join(_COLS)}) VALUES %s", values)
        if rejects:
            execute_values(
                cur, "INSERT INTO staging.rejects (run_date, source, reason, payload) VALUES %s",
                [(x["run_date"], x["source"], x["reason"], Json(x["payload"], dumps=_dumps)) for x in rejects])
    return {"source": source, "rows": len(rows), "rejects": len(rejects)}


def _dumps(obj) -> str:
    import json
    return json.dumps(obj, default=str)
