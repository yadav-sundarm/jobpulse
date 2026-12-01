# JobPulse: Job-Market Analytics ETL Pipeline

An end-to-end, orchestrated data pipeline that ingests job postings from three sources, cleans and normalizes them, extracts skills, loads them into a Postgres star schema, and serves skill-demand and salary analytics through a Metabase dashboard.

**Current snapshot:** 418 tech postings (Adzuna 180, Hacker News 170, RemoteOK 68), a 173-skill dictionary, and 70 automated tests including an end-to-end run on a real Postgres database.

![JobPulse dashboard](docs/dashboard.png)

## Contents

1. [Project Goals](#project-goals)
2. [Architecture](#architecture)
3. [Tech Stack](#tech-stack)
4. [Dashboard](#dashboard)
5. [Data Sources](#data-sources)
6. [Data Model](#data-model)
7. [Pipeline Stages](#pipeline-stages)
8. [Skill Extraction](#skill-extraction)
9. [Orchestration](#orchestration)
10. [Data Quality](#data-quality)
11. [Repository Structure](#repository-structure)
12. [Setup and Running](#setup-and-running)
13. [Testing](#testing)
14. [Known Limitations](#known-limitations)
15. [Roadmap](#roadmap)
16. [License and Attribution](#license-and-attribution)

Design rationale and the alternatives considered for each major choice are in [docs/DESIGN_DECISIONS.md](docs/DESIGN_DECISIONS.md).

---

## Project Goals

**Questions the pipeline answers**
- Which skills are most in demand right now, and how is demand changing?
- What do salaries look like by market and seniority?
- Which companies are hiring the most?
- How much of the market is remote vs on-site?

**Engineering goals**
- Idempotent, incremental loads: re-running any day never creates duplicates.
- Multi-source ingestion with different shapes and reliability.
- Dimensional modeling (star schema with a bridge table).
- Orchestration with retries, alerts, scheduling, and backfills.
- Data-quality gates that fail the run loudly.
- A fully reproducible environment (`docker compose up`).

**Non-goals:** real-time streaming (daily batch is enough for job postings) and large-scale processing (single-node Postgres is the right tool at this volume).

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        A1[Adzuna API]
        A2[RemoteOK API]
        A3[HN Who is Hiring API]
    end

    subgraph Airflow["Airflow DAG (daily)"]
        E[Extract] --> R[(Raw JSON<br/>data/raw/source/date)]
        R --> S[Stage: parse and load<br/>staging schema]
        S --> T[Transform: clean, normalize,<br/>dedupe, skill extraction]
        T --> L[Load: upsert into<br/>star schema]
        L --> Q[Data quality checks]
    end

    A1 --> E
    A2 --> E
    A3 --> E
    Q --> M[Metabase dashboard]
    L --> PG[(Postgres<br/>dw schema)]
    PG --> M
```

| Layer | Location | Purpose |
|---|---|---|
| Raw | `data/raw/<source>/<YYYY-MM-DD>/*.json` | Immutable copy of exactly what each API returned. Enables replay and debugging. |
| Staging | Postgres schema `staging` | Parsed, typed rows in `staging.postings`, keyed by `(run_date, source, source_posting_id)`. Reloaded per run date. |
| Warehouse | Postgres schema `dw` | Star schema: dimensions, fact table, bridge table. Source of truth for analytics. |
| Marts | Postgres schema `marts` (views) | Pre-aggregated views the dashboard queries. |

---

## Tech Stack

| Concern | Choice |
|---|---|
| Language | Python 3.11 |
| Data wrangling | pandas |
| HTTP | requests + a small retry/backoff helper (`extract/http.py`) |
| Skill extraction | regex dictionary matcher + fuzzy discovery (`difflib`), no heavy NLP model |
| Warehouse | PostgreSQL 16 |
| Orchestration | Apache Airflow 2.x (LocalExecutor) |
| Data quality | SQL/Python gates; Great Expectations optional |
| BI | Metabase |
| Packaging | Docker + Docker Compose |
| Testing | pytest |
| Config/secrets | YAML config + `.env` |

---

## Dashboard

A Metabase dashboard over the `marts` schema:

- **Tech postings:** total count of unique, tech-related postings.
- **Top skills:** the most-requested skills across all sources.
- **Skill share by source:** how each source's skill mix differs (HN and RemoteOK skew toward Python and TypeScript; Adzuna India differs).
- **Salary by market:** median USD salary by market (Remote, United States, India) and seniority.
- **New postings per day:** ingestion volume per source.
- **Salary coverage:** postings with a salary, per source, shown beside the salary chart so thin data is visible.
- **Pipeline health:** the latest data-quality results.

---

## Data Sources

| Source | Type | What it gives | Notes |
|---|---|---|---|
| **Adzuna API** | REST, API key | Structured postings: title, company, location, salary (often estimated), description snippet, category | Free tier with rate limits. Multi-country (India by default). Descriptions are truncated. |
| **RemoteOK API** | REST, no key | Remote postings with tags, salary ranges, full description | Single JSON endpoint. Requires attribution and a custom User-Agent. |
| **HN "Who is Hiring"** | Public API | Monthly thread; each top-level comment is a free-text posting | Unstructured text: the hardest source and the best test of the skill extractor. |

Every extractor implements the same interface and emits a standard record:

```python
{
  "source": "adzuna",
  "source_posting_id": "4829301",
  "title": "...", "company": "...", "location_raw": "...",
  "description": "...", "salary_raw": {...} | None,
  "posted_at": "2026-11-26T09:10:00Z",
  "url": "...", "fetched_at": "...", "payload": {...}   # untouched original
}
```

---

## Data Model

```mermaid
erDiagram
    fact_postings }o--|| dim_source : from
    fact_postings }o--|| dim_company : at
    fact_postings }o--|| dim_location : in
    fact_postings }o--|| dim_date : posted_on
    fact_postings ||--o{ bridge_posting_skill : requires
    bridge_posting_skill }o--|| dim_skill : is
```

**Grain:** one row in `fact_postings` is one unique job posting from one source. A posting seen on five consecutive days stays one row; only `last_seen_date_key` moves.

**Key columns on the fact table**
- `UNIQUE (source_key, source_posting_id)`: the idempotency key for upserts.
- `content_hash`: SHA-256 of normalized title + company + city, used for cross-source dedupe.
- `first_seen_date_key` / `last_seen_date_key`: how long a posting stays active.
- `is_tech` and `is_duplicate`: flags that keep non-tech and duplicate rows auditable while marts exclude them.
- `salary_min_usd` / `salary_max_usd` / `salary_is_estimated`: normalized salary and whether the source modeled it.

The full DDL is in [`sql/`](sql/) (`01_schemas.sql` through `06_marts_views.sql`, all idempotent).

**Marts**

| View | Contents |
|---|---|
| `marts.skill_demand_daily` | Skill, date, posting count, share of postings. For trends; counts a posting once per active day. |
| `marts.skill_demand_by_source` | Distinct postings per skill and source. For top-skills charts; safe to sum. |
| `marts.salary_by_city_role` | Median/p25/p75 salary by city and seniority (groups under 3 postings hidden). |
| `marts.salary_by_market_seniority` | The same by market (Remote / country) and seniority; coarser, so it has enough postings. |
| `marts.salary_coverage` | Postings vs postings with a salary, per source. |
| `marts.top_companies` | Posting counts and distinct skills per company. |
| `marts.remote_share_weekly` | Remote vs on-site share by week. |
| `marts.postings_per_day_by_source` | New postings per day and source. |
| `marts.pipeline_health` | Persisted data-quality results. |
| `marts.skill_candidates_review` | Unknown skills seen in 2+ postings, awaiting review. |

---

## Pipeline Stages

**Extract**
- One extractor per source, same interface (`fetch(run_date) -> list[dict]`).
- Pagination, rate limiting, exponential backoff on 429/5xx.
- Output written untouched to `data/raw/<source>/<run_date>/page_<n>.json`, so transforms can be replayed without calling the API again.

**Stage**
- Parses raw JSON into typed rows in `staging.postings` (delete-and-reload per run date and source).
- Rows that cannot be parsed go to `staging.rejects` with a reason. Rejects are counted and surfaced by the quality gate, never silently dropped.

**Transform**
1. **Clean:** strip HTML, normalize whitespace and unicode.
2. **Location:** map aliases (Bombay/Mumbai, Bengaluru/Bangalore), detect remote from text and tags.
3. **Salary:** parse ranges and units (year/month/hour), convert to USD with a static monthly rate table, flag estimated values.
4. **Title and seniority:** normalize titles, derive seniority with keyword rules.
5. **Dedupe:** within a batch on `(source, source_posting_id)`, and across sources and days on `content_hash`.
6. **HN headers:** the `Company | Role | Location` convention is parsed heuristically; "X is hiring ..." posts without pipes are rescued; updates, fragments and replies are rejected with distinct reasons.
7. **Tech filter:** `is_tech` is FALSE for ads tagged non-tech by the source or with no tech signal.
8. **Skills:** see [Skill Extraction](#skill-extraction).

**Load**
- Dimensions first (`ON CONFLICT DO NOTHING` / `DO UPDATE`), then fact, then bridge.
- The fact upsert uses `LEAST` / `GREATEST` on the seen dates, so out-of-order backfills are safe.
- The whole load runs in one transaction per run date: it either fully succeeds or fully rolls back.
- Duplicate marking is a set-based SQL step: rows sharing a `content_hash` are ranked (has salary, longest description, earliest seen) and all but the best are flagged `is_duplicate`.

---

## Skill Extraction

Two tiers, both in `transform/skills.py`.

**Tier 1: dictionary matcher (always on).**
- `config/skills.yml` holds 173 canonical skills with aliases (`postgres` and `psql` map to `postgresql`).
- Word-boundary regexes, not a tokenizer, because tokenizers split `C++`, `C#`, `.NET`, `Node.js` and `CI/CD`. Lookarounds stop `java` matching inside `javascript` and `sql` inside `mysql` or `nosql`.
- Ambiguous English words (`Go`, `R`, `Excel`, `Swift`, `Spark`) match only in exact case and only with programming context.
- Input is title + cleaned description + source tags. Confidence 1.0, method `dictionary`.

**Tier 2: discovery (on by default; `JOBPULSE_NLP_TIER=off` disables).**
- Reads requirement-style phrases ("experience with X, Y and Z", "proficient in...").
- Near-misses of a known skill (similarity >= 0.86) are added with method `fuzzy` and the similarity as confidence.
- Unknown items become review candidates. Occurrence counts come from posting links, so re-running a day cannot inflate them. Review with `SELECT * FROM marts.skill_candidates_review;` and promote good ones into `skills.yml`.

Embedding similarity and trained NER models are intentionally not used: they add hundreds of MB of dependencies for a modest recall gain over fuzzy matching plus a human-reviewed queue.

---

## Orchestration

One DAG, `jobpulse_daily`: `@daily`, `max_active_runs=1`, `catchup=False`.

```
extract_adzuna ───┐
extract_remoteok ─┼─> check_extract -> stage -> check_staging -> load -> check_load -> refresh_marts
extract_hn_hiring ┘
```

- Extract tasks run in parallel. `check_extract` uses `trigger_rule="all_done"`, so one failed source degrades the day instead of killing it; the gate decides whether enough sources (`JOBPULSE_MIN_SOURCES`, default 2) produced data.
- Tasks retry 3 times with exponential backoff. Quality-gate tasks have `retries=0`, because retrying bad data does not fix it.
- `on_failure_callback` posts to a Slack-compatible webhook when `ALERT_WEBHOOK_URL` is set.
- The only time input is the logical date, so every task is deterministic and re-runnable. Tasks pass small dicts (paths, counts) through XCom, never data.
- Every task wraps a plain function in `jobpulse.pipeline`, so the whole pipeline also runs without Airflow (`make run-day`).

**Backfill:** `make backfill START=2026-11-01 END=2026-11-07`. RemoteOK and Adzuna only return current listings, so for a past date they are never re-fetched (that would label today's data with an old date). Stored raw files are reused if they exist, otherwise the source is skipped. HN threads are historical, so HN backfills fully.

---

## Data Quality

Every check is stored in `dw.quality_results` (exposed as `marts.pipeline_health`). Any `fail` raises `QualityGateError`, fails the DAG run and fires the alert.

| Stage | Check | Fails when |
|---|---|---|
| extract | `records_nonzero` per source | a source returned 0 records |
| extract | `volume_vs_7d_avg` per source | today is under 50% of the last 7 runs' average (warns above 150%) |
| extract | `min_sources_succeeded` | fewer than `JOBPULSE_MIN_SOURCES` sources produced data |
| staging | `rows_loaded`, `reject_rate` per source | no rows, or rejects above the limit (5%; 30% for HN free text) |
| staging | `required_fields_non_null` | any row without id or title |
| staging | optional `ge:*` suite | Great Expectations expectations fail |
| load | `active_postings_on_run_date` | nothing active on the run date |
| load | `no_duplicate_source_ids`, `first_seen_not_after_last_seen`, `salary_min_not_above_max`, `fact_company_fk_valid` | any violating row |
| load | `posted_date_not_in_future` | posted more than 2 days after the run date |
| load | `active_postings_not_collapsing` | active postings drop below 50% of yesterday's (once there are 20+) |
| load | `tech_postings_with_skills` | warns if under 30% of tech postings have a skill |

**Great Expectations (optional):** `quality/ge_checks.py` runs declarative expectations over staged rows when `great_expectations==0.18.22` is installed and `JOBPULSE_USE_GE=on`. It is off by default to keep the Airflow image light.

---

## Repository Structure

```
jobpulse/
├── docker-compose.yml          # Postgres, Airflow (init/webserver/scheduler), Metabase (opt-in profile "bi")
├── docker/                     # Airflow Dockerfile, Postgres first-start script
├── Makefile                    # make up | test | migrate | run-day | backfill | psql ...
├── requirements.txt  .env.example  README.md
├── docs/                       # DESIGN_DECISIONS.md, dashboard.png
├── config/
│   ├── sources.yml             # endpoints, page limits, rate limits per source
│   ├── skills.yml              # 173 skills with aliases and ambiguity rules
│   └── locations.yml           # cities/states/countries, aliases, FX table, Adzuna country codes
├── dags/jobpulse_daily.py      # the Airflow DAG (thin wrapper over jobpulse.pipeline)
├── src/jobpulse/
│   ├── pipeline.py             # every pipeline step as a plain function + a CLI
│   ├── extract/                # base.py, http.py (retries, rate limit), adzuna.py, remoteok.py, hn_hiring.py
│   ├── transform/              # parse.py, clean.py, salary.py, location.py, skills.py, build.py
│   ├── load/                   # staging.py, warehouse.py (upserts, dedupe marking)
│   ├── quality/                # checks.py (gates), ge_checks.py (optional Great Expectations)
│   └── utils/                  # config, db, dates, logging, alerts
├── sql/                        # 01 schemas .. 06 marts views (all idempotent)
├── scripts/                    # backfill.py, seed_dim_date.py
├── tests/                      # unit tests + end-to-end test on real Postgres
└── data/raw/                   # gitignored raw JSON per source per date
```

---

## Setup and Running

**Prerequisites:** Docker Desktop (4 GB RAM allocated to WSL or more, 6 GB recommended), Git, and a free Adzuna API key. On Windows, enable WSL integration for your distro in Docker Desktop (Settings → Resources → WSL Integration) and keep the project inside the WSL filesystem.

```bash
git clone https://github.com/yadav-sundarm/jobpulse.git && cd jobpulse
cp .env.example .env            # add ADZUNA_APP_ID, ADZUNA_APP_KEY, change POSTGRES_PASSWORD
make up                         # Postgres + Airflow (creates airflow_logs/ and data/raw/ first)
make up-bi                      # also starts Metabase (needs ~1 GB more RAM)
```

`dim_date` (2024-2030) and `dim_source` are seeded automatically on first database start. To extend the date range later: `python scripts/seed_dim_date.py --end 2035-12-31`.

| Service | URL |
|---|---|
| Airflow | http://localhost:8080 (login from `.env`, default `admin` / `admin`) |
| Metabase | http://localhost:3000 |
| Postgres | localhost:5433 (from your machine; containers use `postgres:5432`) |

**Connect Metabase to the warehouse** (Admin → Databases → Add database → PostgreSQL): host `postgres`, port `5432`, database `jobpulse`, user `jobpulse`, and the password from `.env`. Use `postgres`, not `localhost`, because Metabase runs inside Docker. Optionally limit the schemas to `marts`.

**Run the pipeline**
```bash
make run-day DATE=2026-11-29              # whole pipeline for one date, without Airflow
docker compose exec airflow-scheduler airflow dags trigger jobpulse_daily   # or through Airflow
make backfill START=2026-11-01 END=2026-11-07
make migrate                              # apply sql/*.sql to an existing database
make psql                                 # open a psql shell on the warehouse
```

**Run one extractor by hand** (writes to `data/raw/<source>/<date>/`)
```bash
docker compose exec airflow-scheduler python -m jobpulse.extract.cli remoteok --date 2026-11-28
docker compose exec airflow-scheduler python -m jobpulse.extract.cli adzuna   --date 2026-11-28
```

**Verify idempotency**
```bash
make run-day DATE=2026-11-29 && make run-day DATE=2026-11-29   # run twice
make psql
SELECT source_key, source_posting_id, COUNT(*) FROM dw.fact_postings GROUP BY 1,2 HAVING COUNT(*) > 1;  -- 0 rows
```

**Configuration** lives in `.env` (secrets, ports, `JOBPULSE_MIN_SOURCES`, `JOBPULSE_NLP_TIER`, `ALERT_WEBHOOK_URL`) and `config/*.yml` (sources, skills, locations).

---

## Testing

`make test` runs the suite inside the Airflow container (70 tests):

- **Transform unit tests:** HTML stripping, company/title normalization, seniority, salary (currency, period, swapped and absurd values), location (aliases, remote), skills (`C++`, `ASP.NET` vs `.NET`, `nosql` vs `sql`, ambiguous `Go`/`R`/`Excel`), skill discovery.
- **Contract tests:** parsers and extractors against fixtures, including real postings captured from the live APIs (no network needed).
- **HTTP tests:** retry on 5xx and connection errors, no retry on 4xx, `Retry-After`, rate limiting.
- **End-to-end test on a real throwaway Postgres database:** loading twice gives identical counts, next-day `last_seen` extension, out-of-order backfill, cross-source duplicate flagged, non-tech excluded from marts, quality results recorded, gate fails loudly.

The end-to-end test creates and drops a database named `jobpulse_test`; it never touches your real data. Without a reachable Postgres, those tests are skipped and the unit tests still run.

---

## Known Limitations

- Job APIs expose current listings, so historical trends accumulate only from when the pipeline starts (HN archives excepted).
- Free API tiers cap volume (the Adzuna key allows a small number of calls), so coverage is a sample of the market, not the whole market.
- **Salary data is thin:** about 26% of tech postings carry a salary (Adzuna 12%, HN 34%, RemoteOK 43%). Adzuna salaries are frequently modeled estimates, flagged with `salary_is_estimated`. HN salaries are parsed from the header only for explicit ranges (`$120-160k`, `£50,000 - £60,000`); a range with `k` but no currency is assumed USD, and "up to X" is ignored. Read salary charts together with `marts.salary_coverage`.
- **Source mix skews skill charts:** HN (startup-heavy, US/Europe) and Adzuna India have different skill mixes, so the dashboard shows skill share per source.
- Adzuna returns a roughly 500-character description snippet, so fewer skills are found for Adzuna than for RemoteOK or HN. This is a source limit, not a bug.
- Exact-hash dedupe misses reworded reposts.
- The skill dictionary needs periodic updates; the discovery tier produces candidates that require review.
- Location parsing only knows the places in `config/locations.yml`; others stay NULL, and many postings give no city at all, so salary-by-city rests on fewer postings than the total (which is why the dashboard uses market instead).
- HN postings are free text and headers are parsed heuristically; a few free-form posts may be missed or rejected.
- A static FX table ignores currency movement within a month.

---

## Roadmap

- Measure skill-extraction precision and recall on a hand-labeled sample.
- Fuzzy or embedding-based cross-source dedupe.
- dbt for the marts layer.
- SCD Type 2 for company attributes.
- More sources (additional APIs or compliant scrapers).
- Cloud deployment (managed Postgres + Airflow on a small VM).
- Skill-demand forecasting.

---

## License and Attribution

MIT. Job data courtesy of Adzuna, RemoteOK (attribution required), and Hacker News.
