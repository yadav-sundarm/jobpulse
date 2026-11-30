"""Staging -> star schema. One transaction per call (the caller's connection), fully idempotent:
re-running a date updates rows in place and never creates duplicates."""
from __future__ import annotations
from psycopg2.extras import RealDictCursor, execute_values

from jobpulse.transform.build import Builder
from jobpulse.utils.config import load_yaml
from jobpulse.utils.dates import date_key, to_date
from jobpulse.utils.logging import get_logger

log = get_logger(__name__)

_FACT_UPSERT = """
INSERT INTO dw.fact_postings
  (source_key, source_posting_id, content_hash, company_key, location_key, posted_date_key,
   first_seen_date_key, last_seen_date_key, title, title_norm, seniority, employment_type,
   salary_min_usd, salary_max_usd, salary_is_estimated, description, url, is_tech)
VALUES %s
ON CONFLICT (source_key, source_posting_id) DO UPDATE SET
  content_hash        = EXCLUDED.content_hash,
  company_key         = EXCLUDED.company_key,
  location_key        = EXCLUDED.location_key,
  posted_date_key     = COALESCE(EXCLUDED.posted_date_key, dw.fact_postings.posted_date_key),
  first_seen_date_key = LEAST(dw.fact_postings.first_seen_date_key, EXCLUDED.first_seen_date_key),
  last_seen_date_key  = GREATEST(dw.fact_postings.last_seen_date_key, EXCLUDED.last_seen_date_key),
  title               = EXCLUDED.title,
  title_norm          = EXCLUDED.title_norm,
  seniority           = EXCLUDED.seniority,
  employment_type     = EXCLUDED.employment_type,
  salary_min_usd      = COALESCE(EXCLUDED.salary_min_usd, dw.fact_postings.salary_min_usd),
  salary_max_usd      = COALESCE(EXCLUDED.salary_max_usd, dw.fact_postings.salary_max_usd),
  salary_is_estimated = COALESCE(EXCLUDED.salary_is_estimated, dw.fact_postings.salary_is_estimated),
  description         = EXCLUDED.description,
  url                 = EXCLUDED.url,
  is_tech             = EXCLUDED.is_tech
RETURNING posting_key, source_key, source_posting_id, (xmax = 0) AS inserted
"""

# Same job seen more than once (same content_hash): keep the richest copy, flag the rest.
_MARK_DUPLICATES = """
WITH ranked AS (
  SELECT posting_key,
         ROW_NUMBER() OVER (
           PARTITION BY content_hash
           ORDER BY (salary_min_usd IS NOT NULL) DESC,
                    length(coalesce(description, '')) DESC,
                    first_seen_date_key ASC, posting_key ASC) AS rn
  FROM dw.fact_postings)
UPDATE dw.fact_postings f SET is_duplicate = (r.rn > 1)
FROM ranked r
WHERE r.posting_key = f.posting_key AND f.is_duplicate IS DISTINCT FROM (r.rn > 1)
"""


def _norm(x):
    return x if x is not None else ""


def sync_skill_dimension(cur) -> dict[str, int]:
    skills = load_yaml("skills.yml")["skills"]
    execute_values(
        cur, "INSERT INTO dw.dim_skill (skill_name, category) VALUES %s "
             "ON CONFLICT (skill_name) DO UPDATE SET category = EXCLUDED.category",
        [(s["name"], s.get("category")) for s in skills])
    cur.execute("SELECT skill_name, skill_key FROM dw.dim_skill")
    return {r["skill_name"]: r["skill_key"] for r in cur.fetchall()}


def _upsert_companies(cur, records) -> dict[str, int]:
    rows = {r["company_norm"]: r["company_display"] for r in records if r["company_norm"]}
    if not rows:
        return {}
    out = execute_values(
        cur, "INSERT INTO dw.dim_company (company_norm, company_display) VALUES %s "
             "ON CONFLICT (company_norm) DO UPDATE SET company_display = EXCLUDED.company_display "
             "RETURNING company_key, company_norm", list(rows.items()), fetch=True)
    return {r["company_norm"]: r["company_key"] for r in out}


def _upsert_locations(cur, records) -> dict[tuple, int]:
    uniq = {(r["city"], r["state"], r["country"], r["is_remote"]) for r in records}
    out = execute_values(
        cur, "INSERT INTO dw.dim_location (city, state, country, is_remote) VALUES %s "
             "ON CONFLICT (COALESCE(city, ''), COALESCE(state, ''), COALESCE(country, ''), is_remote) "
             "DO UPDATE SET is_remote = EXCLUDED.is_remote "
             "RETURNING location_key, city, state, country, is_remote", sorted(uniq, key=str), fetch=True)
    return {(_norm(r["city"]), _norm(r["state"]), _norm(r["country"]), r["is_remote"]): r["location_key"] for r in out}


def load_run(conn, run_date) -> dict:
    run_date = to_date(run_date)
    dkey = date_key(run_date)
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("SELECT * FROM staging.postings WHERE run_date = %s", (run_date,))
        staged = cur.fetchall()
        if not staged:
            log.warning("nothing staged", extra={"run_date": str(run_date)})
            return {"run_date": str(run_date), "staged": 0, "records": 0, "inserted": 0, "updated": 0}

        records, candidates = Builder().build(staged)

        skill_keys = sync_skill_dimension(cur)
        cur.execute("SELECT source_name, source_key FROM dw.dim_source")
        source_keys = {r["source_name"]: r["source_key"] for r in cur.fetchall()}
        company_keys = _upsert_companies(cur, records)
        location_keys = _upsert_locations(cur, records)

        fact_rows = []
        for r in records:
            loc_key = location_keys[(_norm(r["city"]), _norm(r["state"]), _norm(r["country"]), r["is_remote"])]
            posted_key = date_key(r["posted_date"]) if r["posted_date"] else None
            fact_rows.append((
                source_keys[r["source"]], r["source_posting_id"], r["content_hash"],
                company_keys.get(r["company_norm"]), loc_key, posted_key, dkey, dkey,
                r["title"], r["title_norm"], r["seniority"], r["employment_type"],
                r["salary_min_usd"], r["salary_max_usd"], r["salary_is_estimated"],
                r["description"], r["url"], r["is_tech"]))
        returned = execute_values(cur, _FACT_UPSERT, fact_rows, fetch=True)

        key_by_posting = {(x["source_key"], x["source_posting_id"]): x["posting_key"] for x in returned}
        inserted = sum(1 for x in returned if x["inserted"])
        posting_keys = list(key_by_posting.values())

        # Skills are replaced wholesale for every posting touched this run (idempotent).
        cur.execute("DELETE FROM dw.bridge_posting_skill WHERE posting_key = ANY(%s)", (posting_keys,))
        bridge = []
        for r in records:
            pk = key_by_posting[(source_keys[r["source"]], r["source_posting_id"])]
            bridge += [(pk, skill_keys[s], method, conf) for s, method, conf in r["skills"] if s in skill_keys]
        if bridge:
            execute_values(
                cur, "INSERT INTO dw.bridge_posting_skill (posting_key, skill_key, extraction_method, confidence) "
                     "VALUES %s ON CONFLICT DO NOTHING", bridge)

        # Skill-review queue. Occurrence counts are derived from posting links (never incremented), so
        # re-running a day cannot inflate them; candidates no longer linked to any posting are removed.
        cur.execute("DELETE FROM dw.skill_candidate_postings WHERE posting_key = ANY(%s)", (posting_keys,))
        cand_rows, links = {}, []
        for r in records:
            pk = key_by_posting[(source_keys[r["source"]], r["source_posting_id"])]
            for text, nearest, sim in r["candidates"]:
                cand_rows[text] = (text, nearest, sim)
                links.append((text, pk))
        if cand_rows:
            execute_values(
                cur, "INSERT INTO dw.skill_candidates (candidate_text, nearest_skill, similarity) VALUES %s "
                     "ON CONFLICT (candidate_text) DO UPDATE SET nearest_skill = EXCLUDED.nearest_skill, "
                     "similarity = EXCLUDED.similarity", list(cand_rows.values()))
            execute_values(
                cur, "INSERT INTO dw.skill_candidate_postings (candidate_text, posting_key) VALUES %s "
                     "ON CONFLICT DO NOTHING", links)
        cur.execute("DELETE FROM dw.skill_candidates c WHERE NOT EXISTS "
                    "(SELECT 1 FROM dw.skill_candidate_postings l WHERE l.candidate_text = c.candidate_text)")
        cur.execute("UPDATE dw.skill_candidates c SET occurrences = x.n FROM "
                    "(SELECT candidate_text, count(*) AS n FROM dw.skill_candidate_postings GROUP BY 1) x "
                    "WHERE x.candidate_text = c.candidate_text")

        cur.execute(_MARK_DUPLICATES)
        cur.execute("SELECT count(*) AS n FROM dw.fact_postings WHERE is_duplicate")
        duplicates_total = cur.fetchone()["n"]

    stats = {"run_date": str(run_date), "staged": len(staged), "records": len(records), "inserted": inserted,
             "updated": len(records) - inserted, "skill_links": len(bridge), "duplicates_total": duplicates_total,
             "skill_candidates": len(cand_rows)}
    log.info("warehouse load complete", extra=stats)
    return stats
