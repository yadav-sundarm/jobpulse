# JobPulse: Job-Market Analytics ETL Pipeline

An end-to-end, orchestrated data pipeline that ingests job postings from three sources, cleans and normalizes them, extracts skills with NLP, loads them into a Postgres star schema, and serves skill-demand and salary analytics through a Metabase dashboard.

> **Fill in after your first full run:** `~X postings/day`, `Y% duplicates removed`, `Z skills tracked`, `N days of history`.

---

## Table of Contents

1. [Project Goals](#1-project-goals)
2. [Architecture](#2-architecture)
3. [Tech Stack](#3-tech-stack)
4. [Repository Structure](#4-repository-structure)
5. [Data Sources](#5-data-sources)
6. [Data Model](#6-data-model)
7. [Pipeline Stages](#7-pipeline-stages)
8. [Skill Extraction (NLP)](#8-skill-extraction-nlp)
9. [Orchestration (Airflow)](#9-orchestration-airflow)
10. [Data Quality](#10-data-quality)
11. [Dashboard](#11-dashboard)
12. [Design Decisions and Alternatives](#12-design-decisions-and-alternatives)
13. [Setup and Running](#13-setup-and-running)
14. [Testing](#14-testing)
15. [Known Limitations](#15-known-limitations)
16. [Roadmap](#16-roadmap)
17. [7-Day Build Plan](#17-7-day-build-plan)
18. [Resume Bullets](#18-resume-bullets)

---

## 1. Project Goals

**Business questions the pipeline answers**
- Which skills are most in demand right now, and how is demand changing week over week?
- What do salaries look like by city, role, and seniority?
- Which companies are hiring the most?
- How much of the market is remote vs on-site?

**Engineering goals (what this project is meant to demonstrate)**
- Idempotent, incremental loads: re-running any day never creates duplicates.
- Multi-source ingestion with different shapes and reliability.
- Dimensional modeling (star schema with a bridge table).
- Orchestration with retries, alerts, scheduling, and backfills.
- Data-quality gates that fail the run loudly.
- Fully reproducible environment (`docker compose up`).

**Non-goals**
- Real-time streaming (batch daily is enough for job postings).
- Petabyte scale (single-node Postgres is the right tool; see D4).

---

## 2. Architecture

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

**Layers**

| Layer | Location | Purpose |
|---|---|---|
| Raw | `data/raw/<source>/<YYYY-MM-DD>/*.json` | Immutable copy of exactly what the API returned. Enables replay and debugging. |
| Staging | Postgres schema `staging` | Parsed, typed rows in one `staging.postings` table (with a `source` column), keyed by `(run_date, source, source_posting_id)`. Reloaded per run date. |
| Warehouse | Postgres schema `dw` | Star schema: dimensions, fact table, bridge table. Source of truth for analytics. |
| Marts | Postgres schema `marts` (views) | Pre-aggregated views that the dashboard queries. |

---

## 3. Tech Stack

| Concern | Choice |
|---|---|
| Language | Python 3.11 |
| Data wrangling | pandas |
| HTTP | requests + a small retry/backoff helper (`extract/http.py`) |
| Skill extraction | regex dictionary matcher + fuzzy discovery (`difflib`), no heavy NLP model |
| Warehouse | PostgreSQL 16 |
| Orchestration | Apache Airflow 2.x (LocalExecutor) |
| Data quality | SQL/Python gates always; Great Expectations optional |
| BI | Metabase |
| Packaging | Docker + Docker Compose |
| Testing | pytest |
| Config/secrets | `.env` + YAML config |

---

## 4. Repository Structure

```
jobpulse/
├── docker-compose.yml          # Postgres, Airflow (init/webserver/scheduler), Metabase (opt-in profile "bi")
├── docker/                     # Airflow Dockerfile, Postgres first-start script
├── Makefile                    # make up | test | migrate | run-day | backfill | psql ...
├── requirements.txt  .env.example  README.md
├── docs/LEARNING_GUIDE.md      # plain-language tour: read this first if the code feels like a lot
├── config/
│   ├── sources.yml             # endpoints, page limits, rate limits per source
│   ├── skills.yml              # ~173 skills with aliases and ambiguity rules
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

## 5. Data Sources

| Source | Type | What it gives | Notes |
|---|---|---|---|
| **Adzuna API** | REST, API key | Structured postings: title, company, location, salary (often estimated), description snippet, category | Free tier with rate limits. Multi-country. India endpoint available. Descriptions are truncated. |
| **RemoteOK API** | REST, no key | Remote postings with tags, salary ranges, full description | Single JSON endpoint. Requires attribution and a custom User-Agent. |
| **HN "Who is Hiring"** | Public API (Firebase/Algolia) | Monthly thread; each top-level comment is a free-text posting | Unstructured text, which makes it the hardest source and the best test of the NLP extractor. |

**Why three sources with different shapes:** one source proves you can call an API. Three sources with different schemas, quality, and update patterns prove you can design a *common model* and handle *source-specific mess*. See D2.

**Source contract.** Every extractor implements the same interface and emits a standard record:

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

## 6. Data Model

### 6.1 Star schema

```mermaid
erDiagram
    fact_postings }o--|| dim_source : from
    fact_postings }o--|| dim_company : at
    fact_postings }o--|| dim_location : in
    fact_postings }o--|| dim_date : posted_on
    fact_postings ||--o{ bridge_posting_skill : requires
    bridge_posting_skill }o--|| dim_skill : is
```

### 6.2 Tables (summary DDL)

```sql
CREATE TABLE dw.dim_date (
  date_key INT PRIMARY KEY,            -- 20261127
  full_date DATE NOT NULL UNIQUE,
  year INT, month INT, day INT, iso_week INT, day_of_week INT, is_weekend BOOLEAN
);

CREATE TABLE dw.dim_source (
  source_key SMALLSERIAL PRIMARY KEY,
  source_name TEXT NOT NULL UNIQUE
);

CREATE TABLE dw.dim_company (
  company_key SERIAL PRIMARY KEY,
  company_norm TEXT NOT NULL UNIQUE,   -- lowercased, suffix-stripped (Inc, Ltd, Pvt)
  company_display TEXT NOT NULL
);

CREATE TABLE dw.dim_location (
  location_key SERIAL PRIMARY KEY,
  city TEXT, state TEXT, country TEXT,
  is_remote BOOLEAN NOT NULL DEFAULT FALSE,
  UNIQUE (city, state, country, is_remote)
);

CREATE TABLE dw.dim_skill (
  skill_key SERIAL PRIMARY KEY,
  skill_name TEXT NOT NULL UNIQUE,     -- canonical: 'postgresql'
  category TEXT                        -- language / framework / database / cloud / tool
);

CREATE TABLE dw.fact_postings (
  posting_key BIGSERIAL PRIMARY KEY,
  source_key SMALLINT NOT NULL REFERENCES dw.dim_source,
  source_posting_id TEXT NOT NULL,
  content_hash CHAR(64) NOT NULL,      -- cross-source dedupe fingerprint
  company_key INT REFERENCES dw.dim_company,
  location_key INT REFERENCES dw.dim_location,
  posted_date_key INT REFERENCES dw.dim_date,
  first_seen_date_key INT NOT NULL REFERENCES dw.dim_date,
  last_seen_date_key INT NOT NULL REFERENCES dw.dim_date,
  title TEXT NOT NULL,
  title_norm TEXT,
  seniority TEXT,                      -- intern / junior / mid / senior / lead
  employment_type TEXT,
  salary_min_usd NUMERIC(12,2),
  salary_max_usd NUMERIC(12,2),
  salary_is_estimated BOOLEAN,
  description TEXT,
  url TEXT,
  is_tech BOOLEAN NOT NULL DEFAULT TRUE,        -- FALSE for non-tech ads (e.g. a sales role)
  is_duplicate BOOLEAN NOT NULL DEFAULT FALSE,  -- same job already counted (same content_hash)
  UNIQUE (source_key, source_posting_id)   -- the idempotency key
);

CREATE TABLE dw.bridge_posting_skill (
  posting_key BIGINT REFERENCES dw.fact_postings ON DELETE CASCADE,
  skill_key INT REFERENCES dw.dim_skill,
  extraction_method TEXT NOT NULL,     -- 'dictionary' | 'ner' | 'embedding'
  confidence REAL,
  PRIMARY KEY (posting_key, skill_key)
);
```

### 6.3 Grain

> **One row in `fact_postings` = one unique job posting from one source.**

A posting seen on 5 consecutive days stays as **one row**; only `last_seen_date_key` moves. This is what makes "active postings over time" and "time-to-fill proxy" possible.

### 6.4 Marts (views for the dashboard)

- `marts.skill_demand_daily`: skill, date, posting count, share of postings (for trends; counts a posting once per active day)
- `marts.skill_demand_by_source`: distinct postings per skill and source (for top-skills charts; safe to sum)
- `marts.salary_by_city_role`: median/p25/p75 salary by city and seniority (groups under 3 postings hidden)
- `marts.salary_by_market_seniority`: the same by market (Remote / country) and seniority; coarser, so it has enough postings
- `marts.salary_coverage`: postings vs postings with a salary, per source; show it beside every salary chart
- `marts.top_companies`: posting counts and distinct skills
- `marts.remote_share_weekly`

---

## 7. Pipeline Stages

### 7.1 Extract
- One extractor class per source, same interface (`fetch(run_date) -> list[dict]`).
- Pagination, rate limiting, exponential backoff on 429/5xx.
- Output written untouched to `data/raw/<source>/<run_date>/page_<n>.json`.
- Extract is **replayable**: if transform logic changes, re-run from raw without hitting the API again.

### 7.2 Stage
- Parse raw JSON into typed rows in `staging.postings` (delete-and-reload for the given `run_date` and source).
- Reject rows that cannot be parsed to a `staging.rejects` table with the reason. Rejects are counted and surfaced in the quality step, never silently dropped.

### 7.3 Transform
1. **Clean:** strip HTML, normalize whitespace and unicode, trim.
2. **Location:** map aliases (Bombay/Mumbai, Bengaluru/Bangalore), detect remote from text and tags.
3. **Salary:** parse ranges and units (per year/month/hour), convert to USD with a static monthly rate table, flag estimated values.
4. **Title and seniority:** normalize titles, derive seniority via keyword rules.
5. **Dedupe:**
   - Within a batch: on `(source, source_posting_id)`, keeping the richest copy.
   - Across sources and days: `content_hash = sha256(normalized_title + company_norm + city)`; the same job on two boards is counted once (see Duplicate marking below).
   - **HN headers:** the `Company | Role | Location` convention is followed loosely, so the role is the first field containing a role word that is not a URL (else `Unspecified role`); "X is hiring ..." posts without pipes are rescued; updates, fragments and replies are rejected with distinct reasons (`update or closed notice`, `fragment (not a posting)`, `no recognisable header`).
   - **Tech filter:** `is_tech` is FALSE for ads tagged non-tech by the source or with no tech signal (no skill found and no tech word in the title). Real example from the data: RemoteOK's "Appointment Setter" is tagged `non tech`.
6. **Skills:** see section 8.

### 7.4 Load
- Dimensions first (`INSERT ... ON CONFLICT DO NOTHING` / `DO UPDATE`), then fact, then bridge.
- Fact upsert:

```sql
INSERT INTO dw.fact_postings (...)
VALUES (...)
ON CONFLICT (source_key, source_posting_id) DO UPDATE
SET first_seen_date_key = LEAST(dw.fact_postings.first_seen_date_key, EXCLUDED.first_seen_date_key),
    last_seen_date_key  = GREATEST(dw.fact_postings.last_seen_date_key, EXCLUDED.last_seen_date_key),
    salary_min_usd      = COALESCE(EXCLUDED.salary_min_usd, dw.fact_postings.salary_min_usd),
    description         = EXCLUDED.description;  -- (LEAST/GREATEST make out-of-order backfills safe)
```
- Bridge rows for a re-processed posting are deleted and re-inserted inside the same transaction.
- The whole load runs in **one transaction per run date**: it either fully succeeds or fully rolls back.
- **Duplicate marking** is a set-based SQL step after the upsert: rows sharing a `content_hash` are ranked (has salary, longest description, earliest seen) and everything but the best is flagged `is_duplicate`. Marts ignore flagged rows.

### 7.5 Quality gate
- Runs after load. A failed check fails the DAG run and fires an alert. See section 10.

---

## 8. Skill Extraction (NLP)

Two tiers, both implemented in `transform/skills.py`.

**Tier 1: dictionary matcher (always on)**
- `config/skills.yml` holds ~87 canonical skills with aliases (`postgres`, `psql` map to `postgresql`).
- Word-boundary **regexes**, not spaCy's tokenizer, because tokenizers split `C++`, `C#`, `.NET`, `Node.js` and `CI/CD`. Lookarounds stop `java` matching inside `javascript` and `sql` inside `mysql`/`nosql`; `ASP.NET` yields `asp.net`, not `.net`.
- Ambiguous English words (`Go`, `R`, `Excel`, `Swift`, `Spark`) match only in exact case **and** only when the text has programming context, and not in phrases like "Go to market" or "Excel in a fast-paced...".
- Input is title + cleaned description + source tags. Confidence 1.0, method `dictionary`.

**Tier 2: discovery (on by default, `JOBPULSE_NLP_TIER=off` disables)**
- Looks at requirement-style phrases ("experience with X, Y and Z", "proficient in...", "familiar with...").
- Items that are near-misses of a known skill (`Postgre SQL` vs `postgresql`, similarity >= 0.86) are added with method `fuzzy` and the similarity as confidence.
- Unknown items become **review candidates**, with precision-first rules learned from the first real run: single-token names only (phrases such as "forward deployed engineering" are not skills), capitalised or symbol-bearing, never the employer's own name, and a nearest-skill hint only when it is a genuine near-match (otherwise NULL, so you are not misled by hints like `hibernate ~ kubernetes`).
- Occurrence counts are derived from posting links (`dw.skill_candidate_postings`), so re-running a day cannot inflate them. **Review queue:** `SELECT * FROM marts.skill_candidates_review;` lists candidates seen in 2+ postings; promote good ones into `skills.yml`.
- `is_tech` counts skills from every category except `analytics`, `compliance` and `business` (Excel, statistics, GDPR, Salesforce...), so a sales ad that mentions Excel stays non-tech.

**Not implemented (and why):** embedding similarity / a trained NER model. They add a heavy dependency (hundreds of MB, slow on an 8 GB machine) for a modest recall gain over fuzzy matching plus a human-reviewed queue. Listed in the roadmap.

**Evaluation (to do after your first real run).** Hand-label ~50 postings and fill in:

| Tier | Precision | Recall |
|---|---|---|
| Dictionary | _fill in_ | _fill in_ |
| Dictionary + discovery | _fill in_ | _fill in_ |

---

## 9. Orchestration (Airflow)

**One DAG, `jobpulse_daily`**, `@daily`, `max_active_runs=1`, `catchup=False`.

```
extract_adzuna ───┐
extract_remoteok ─┼─> check_extract -> stage -> check_staging -> load -> check_load -> refresh_marts
extract_hn_hiring ┘
```

- Extract tasks run in **parallel**. `check_extract` uses `trigger_rule="all_done"`, so it runs even if a source failed; the gate then decides whether enough sources (`JOBPULSE_MIN_SOURCES`, default 2) produced data. One flaky source degrades the day instead of killing it.
- `retries=3` with exponential backoff on tasks; **quality-gate tasks have `retries=0`** (retrying bad data does not fix it).
- `on_failure_callback` posts to a Slack-compatible webhook if `ALERT_WEBHOOK_URL` is set.
- The only time input is the logical date `ds`, so every task is deterministic and re-runnable.
- Tasks pass small dicts (paths, counts) through XCom, never data.
- Every task is a thin wrapper over a function in `jobpulse.pipeline`, so you can run everything without Airflow: `make run-day DATE=2026-11-29`.

**Backfill:** `make backfill START=2026-11-01 END=2026-11-07` (through Airflow) or add `--no-airflow` in `scripts/backfill.py` for a plain loop.

> **Backfill limits (honest):** RemoteOK and Adzuna only return *current* listings. For a past date, `run_extract` never re-fetches them (that would label today's data with an old date and corrupt `first_seen`); it reuses stored raw files if they exist, otherwise skips. HN threads are historical, so HN backfills fully. Backfill is also order-safe: `first_seen` uses `LEAST` and `last_seen` uses `GREATEST`.

---

## 10. Data Quality

Every check is stored in `dw.quality_results` (visible in the `marts.pipeline_health` view). Any `fail` raises `QualityGateError`, fails the DAG run and fires the alert.

| Stage | Check | Fails when |
|---|---|---|
| extract | `records_nonzero` per source | a source returned 0 records |
| extract | `volume_vs_7d_avg` per source | today < 50% of the last 7 runs' average (warns above 150%) |
| extract | `min_sources_succeeded` | fewer than `JOBPULSE_MIN_SOURCES` sources produced data |
| staging | `rows_loaded`, `reject_rate` per source | no rows, or rejects above the limit (5%; 30% for HN, which is free text) |
| staging | `required_fields_non_null` | any row without id or title |
| staging | optional `ge:*` suite | Great Expectations expectations fail (see below) |
| load | `active_postings_on_run_date` | nothing active on the run date |
| load | `no_duplicate_source_ids`, `first_seen_not_after_last_seen`, `salary_min_not_above_max`, `fact_company_fk_valid` | any violating row |
| load | `posted_date_not_in_future` | posted more than 2 days after the run date |
| load | `active_postings_not_collapsing` | active postings drop below 50% of yesterday's (once there are 20+) |
| load | `tech_postings_with_skills` | warns if under 30% of tech postings have a skill |

**Great Expectations (optional):** `quality/ge_checks.py` runs declarative expectations over staged rows when `great_expectations==0.18.22` is installed and `JOBPULSE_USE_GE=on`. It is off by default so the Airflow image stays light and free of dependency clashes.

---

## 11. Dashboard

Metabase connected to the `marts` schema. Tabs and charts:

1. **Skill Demand:** top 20 skills (bar), skill trend over time (line), skill co-occurrence (e.g. Python + SQL).
2. **Salary:** median salary by city (bar), salary distribution by seniority (box/histogram).
3. **Market:** postings per day by source, remote vs on-site share, top hiring companies.
4. **Pipeline Health:** run status, rows per source per day, quality check pass rate, reject rate.

Screenshots go in `docs/`.

---

## 12. Design Decisions and Alternatives

Each decision lists **what was chosen, why, what else could have been used, and what is given up.**

### D1. Domain: job-market analytics
- **Why:** Real, messy, multi-source data; the output is useful to the author and recruiters; natural for both data-engineering and analytics roles; free sources exist.
- **Alternatives:** NSE stock data + news sentiment (cleaner but extremely common), Mumbai air-quality/weather/traffic (distinctive but sources are patchy), e-commerce clickstream (needs synthetic data).
- **Trade-off:** Job APIs return current listings, so historical analysis requires the pipeline to run for a while (mitigated with HN archives and stored raw files).

### D2. Three sources
- **Why:** Different shapes (structured API, tag-based API, free text) force a canonical model and source-specific adapters. Cross-source dedupe becomes a real problem rather than a toy.
- **Alternatives:** A single source (simpler, weak signal), scraped HTML sites (more sources but brittle and often against terms of service).
- **Why HN as the third source instead of a scraped site:** It has a public API, so it is stable and legal, and its free-text format stress-tests the NLP extractor. Scraping can be added later as an adapter (`extract/scraper_template.py`) if `robots.txt` and terms allow it.
- **Trade-off:** More code and more failure modes; mitigated by the shared `Extractor` interface.

### D3. ETL in Python + pandas
- **Why:** The author's existing stack, flexible for text processing and NLP, fast enough for tens of thousands of rows/day.
- **Alternatives:** Apache Spark / PySpark (overkill below ~10M rows, heavy to run), Polars (faster and more memory-efficient, smaller ecosystem and fewer tutorials), dbt for all transforms (excellent for SQL transforms, but NLP and API extraction still need Python).
- **Trade-off:** pandas is single-node and memory-bound; fine at this scale and a clear upgrade path exists (Polars or Spark).

### D4. PostgreSQL as the warehouse
- **Why:** Free, runs in Docker, supports `ON CONFLICT` upserts, window functions, CTEs, JSONB, and full-text search; Metabase connects natively. SQL skills transfer to every other warehouse.
- **Alternatives:** BigQuery/Snowflake/Redshift (real cloud warehouses, but cost, account setup, and less reproducible), DuckDB (excellent for analytics, single-file; weaker for concurrent multi-service access), SQLite (no concurrency, limited types), MySQL (weaker analytical SQL).
- **Trade-off:** Row-oriented storage is slower for large scans than columnar warehouses; irrelevant at this volume.

### D5. Star schema (not OBT, 3NF, or Data Vault)
- **Why:** Simple for analysts, fast aggregations, and the standard interview-expected model. Facts and dimensions map cleanly to the questions in section 1.
- **Alternatives:** One Big Table (simplest to query, but duplicates data and makes skill analysis awkward), 3NF normalized (good for OLTP, many joins for analytics), Data Vault (great for auditable multi-source enterprise warehouses, heavy ceremony for a single-team project).
- **Trade-off:** Some denormalization and dimension-maintenance logic.

### D6. Many-to-many skills via a bridge table
- **Why:** A posting has many skills and a skill appears in many postings. A bridge table keeps the fact grain clean and allows skill counts and co-occurrence with plain SQL.
- **Alternatives:** Array/JSONB column on the fact (compact and easy to load, but harder to index and aggregate), one wide boolean column per skill (breaks whenever a skill is added), a fact row per posting-skill (changes the grain and inflates counts for other measures).
- **Trade-off:** One more join, more rows.

### D7. Surrogate keys plus a natural-key unique constraint
- **Why:** Surrogate integer keys keep joins fast and insulate the warehouse from source ID changes; the `UNIQUE (source_key, source_posting_id)` natural key is what makes upserts idempotent.
- **Alternatives:** Natural keys as primary keys (simple but composite and wide), UUIDs (no coordination needed but larger, slower joins).

### D8. Slowly changing dimensions: Type 1 (overwrite)
- **Why:** Company names and locations rarely change in meaningful ways for this analysis; history is not a requirement.
- **Alternatives:** SCD Type 2 (versioned rows with valid_from/valid_to; correct for tracking changes, more complex joins).
- **Where history *is* kept:** on the fact via `first_seen_date_key` and `last_seen_date_key`.

### D9. Immutable raw layer on disk (JSON files)
- **Why:** Lets you replay transforms without re-calling APIs, supports debugging, and protects against sources changing or disappearing. Partitioned by source and date.
- **Alternatives:** Store raw as JSONB in Postgres (queryable, but bloats the DB), object storage such as S3/MinIO (production-grade; adds a service), skip raw entirely (simplest, but no replay).
- **Trade-off:** Disk usage; mitigated by gzip and a retention policy.

### D10. Hybrid ETL: transform in Python, stage and load in Postgres
- **Why:** NLP, text cleaning, and API handling are awkward in SQL; set-based dedupe, upserts, and aggregations are ideal in SQL. Each tool does what it is best at.
- **Alternatives:** Pure ELT with dbt (load raw, transform everything in-warehouse; the modern standard, but skill extraction does not fit SQL), pure in-Python (loses transactional guarantees).

### D11. Idempotency via UPSERT
- **Why:** `INSERT ... ON CONFLICT DO UPDATE` is atomic, cheap, and safe under retries and re-runs.
- **Alternatives:** Delete-then-insert by date partition (simple, but can lose data if the insert fails without a transaction), truncate-and-reload (fine for tiny data, loses `first_seen` history), `MERGE` (Postgres 15+; standard SQL, similar semantics).

### D12. Incremental loads by run date
- **Why:** Each run processes only that logical date's data, so cost is constant and runs are independent.
- **Alternatives:** Full reload daily (simple, wasteful and loses history), high-watermark on `updated_at` (needs source support, which these APIs lack).

### D13. Cross-source dedupe via content hash
- **Why:** The same posting often appears on multiple boards; a normalized `sha256(title|company|city)` catches most cases cheaply and deterministically.
- **Alternatives:** Fuzzy matching (rapidfuzz/Levenshtein; catches near-duplicates, slower and needs tuning), MinHash/LSH on descriptions (scales well, more complex), embeddings similarity (most accurate, expensive).
- **Trade-off:** Exact hash misses reworded duplicates. Fuzzy matching is listed in the roadmap.

### D14. Airflow for orchestration
- **Why:** Most recognized orchestrator in data engineering job descriptions; first-class scheduling, retries, backfills, alerting, and a UI for run history.
- **Alternatives:** cron + shell/Python (zero overhead, no retries/UI/backfill semantics), Prefect (nicer developer experience, smaller hiring footprint), Dagster (asset-based and excellent, steeper concepts), GitHub Actions scheduled workflows (free and simple, not a real orchestrator).
- **Trade-off:** Heaviest part of the setup (Docker memory, config). Mitigated by using the official compose file with `LocalExecutor` and Postgres as the metadata DB.

### D15. TaskFlow API, LocalExecutor, tiny XComs
- **Why:** The `@task` decorator gives cleaner Python-first DAGs; `LocalExecutor` avoids Celery/Redis infrastructure; passing only paths and counts through XCom avoids metadata-DB bloat.
- **Alternatives:** Classic operators (more verbose), CeleryExecutor/KubernetesExecutor (needed for distributed scale, unnecessary here).

### D16. Daily batch, not streaming
- **Why:** Job postings change slowly; daily freshness is enough.
- **Alternatives:** Kafka + stream processing (valuable skill, solves a problem this data does not have).

### D17. Dictionary-first skill extraction, with a fuzzy discovery tier
- **Why:** A curated dictionary is fast, deterministic, explainable and measurable. The second tier adds *recall* without risking precision: near-misses map to known skills, and unknown candidates wait in a review queue for a human.
- **Why regex instead of spaCy for tier 1:** tokenizers split `C++`, `C#`, `.NET`, `Node.js`, `CI/CD`; word-boundary regexes with lookarounds handle them exactly. Ambiguous words (`Go`, `R`, `Excel`) need case plus context rules anyway.
- **Alternatives:** LLM-based extraction (accurate and flexible, but per-posting cost, latency, nondeterminism), pretrained skill-NER or embedding models (better recall on unseen skills, but hundreds of MB and slow on small machines), TF-IDF keywords (finds frequent terms, not necessarily skills).
- **Trade-off:** The dictionary needs maintenance (the review queue is the maintenance loop); fuzzy matching can occasionally map wrongly, so its confidence is stored and filterable.

### D18. Salary normalization to USD with a static rate table
- **Why:** Comparisons across sources and countries need one currency; a versioned monthly rate table keeps runs deterministic.
- **Alternatives:** Live FX API (more accurate, adds a dependency and makes reruns non-reproducible), keep local currency (no cross-country comparison).
- **Also:** `salary_is_estimated` flags Adzuna's modeled salaries so they are not mixed silently with posted salaries.

### D19. Python/SQL quality gates, with optional Great Expectations
- **Why:** Gates written as plain functions and SQL are easy to read, test and run anywhere; results are persisted in `dw.quality_results` and exposed as a Pipeline Health view. Great Expectations adds declarative, reportable validation over staged rows and is an optional module because it is heavy and dependency-sensitive inside the Airflow image.
- **Alternatives:** Pandera (lightweight DataFrame schemas), dbt tests (excellent if dbt is adopted), Soda Core (YAML checks), asserts only (fast, no history).
- **Trade-off:** Hand-written gates do not generate GE's HTML data docs; GE has a learning curve and verbose config.

### D20. Metabase for BI
- **Why:** Runs in one container, connects to Postgres in minutes, and is good enough for clean dashboards, which keeps effort on the pipeline.
- **Alternatives:** Apache Superset (more powerful, heavier setup), Streamlit (fully custom, code-based, more work), Power BI/Tableau (industry-standard, but not easily containerized or shareable from a repo), Grafana (time-series oriented).

### D21. Docker Compose for the whole stack
- **Why:** One command reproduces the entire environment (Postgres, Airflow, Metabase), which is vital for reviewers and recruiters.
- **Alternatives:** Local installs (non-reproducible), Kubernetes/Helm (production-grade, unnecessary complexity), managed cloud services (cost, setup, vendor lock-in).

### D22. Config in YAML and secrets in `.env`
- **Why:** Skills, locations, and source settings change without code changes; secrets never enter git.
- **Alternatives:** Hardcoding (fast, unmaintainable), a config DB table (flexible, overkill).

### D23. Structured logging and failure alerts
- **Why:** Silent failures are the worst pipeline bug. JSON logs with `run_date`, `source`, and `row_counts` make debugging fast; alerts tell you before a dashboard goes stale.
- **Alternatives:** Print statements (not searchable), full observability stack such as Prometheus/Grafana/ELK (powerful, out of scope).

### D24. Respectful data collection
- **Why:** API terms, rate limits, and attribution are honored (RemoteOK attribution, Adzuna quotas, HN public API). Only data needed for analytics is stored.
- **Alternative rejected:** Aggressive scraping of sites that prohibit it.

### D25. Source-aware backfill (never fetch "now" and call it "then")
- **Why:** Adzuna and RemoteOK return only current listings. Fetching today and labelling it with an old date would corrupt `first_seen`. So extraction for past dates reuses stored raw files or skips; only HN (historical threads) is re-fetched.
- **Alternatives:** Always fetch (simple, wrong history), refuse backfills entirely (safe, unhelpful), snapshot the raw layer daily and replay it (this is what the raw layer enables).

### D26. `is_tech` filter and `is_duplicate` flag instead of deleting rows
- **Why:** Non-tech and duplicate postings stay in the fact table (auditable, reversible if a rule changes) but marts exclude them. Deleting would lose information and break idempotent re-runs.
- **Alternatives:** Drop at ingestion (smaller tables, irreversible), separate tables (more joins).

### D27. Pipeline logic as plain functions, Airflow as a thin wrapper
- **Why:** `jobpulse.pipeline` runs without Airflow (`make run-day`) and is unit/integration-testable; DAG tasks just call it. Debugging a failed day does not require the scheduler.
- **Alternatives:** Logic inside operators/DAG file (less code, hard to test), BashOperator calling scripts (loose coupling, poor error handling).

---

## 13. Setup and Running

**Prerequisites:** Docker Desktop (>= 4 GB RAM allocated to WSL with swap enabled; 6 GB recommended), Git, an Adzuna API key (free).

```bash
git clone <repo-url> && cd jobpulse
cp .env.example .env            # add ADZUNA_APP_ID, ADZUNA_APP_KEY, alert webhook
mkdir -p airflow_logs data/raw   # create these yourself, or Docker makes them root-owned and Airflow crashes
docker compose up -d --build              # Postgres + Airflow (low-memory default)
docker compose --profile bi up -d        # add Metabase when you need the dashboard
# dim_date (2024-2030) and dim_source are seeded automatically on first DB start.
# To extend the date range later: python scripts/seed_dim_date.py --end 2035-12-31
```

| Service | URL |
|---|---|
| Airflow | http://localhost:8080 |
| Metabase | http://localhost:3000 |
| Postgres | localhost:5432 |

**Run the pipeline**
```bash
make run-day DATE=2026-11-29              # whole pipeline for one date, without Airflow
docker compose exec airflow-scheduler airflow dags trigger jobpulse_daily   # or through Airflow
make backfill START=2026-11-01 END=2026-11-07
make migrate                              # apply sql/*.sql to a database that already existed
```

**Run an extractor by hand** (writes to `data/raw/<source>/<date>/`)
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

---

## 14. Testing

`make test` runs everything inside the Airflow container (70 tests):
- **Transform unit tests:** HTML stripping, company/title normalization, seniority, salary (currency, period, swapped and absurd values), location (aliases, remote, short-alias rules), skills (`C++`, `ASP.NET` vs `.NET`, `nosql` vs `sql`, ambiguous `Go`/`R`/`Excel`), skill discovery.
- **Contract tests:** parsers and extractors against fixtures, including two **real** postings captured from the live APIs (no network needed).
- **HTTP tests:** retry on 5xx/connection errors, no retry on 4xx, `Retry-After`, rate limiting.
- **End-to-end test on a real throwaway Postgres database:** load twice with identical counts, next-day `last_seen` extension, out-of-order backfill, cross-source duplicate flagged, non-tech excluded from marts, quality results recorded, gate fails loudly.

The end-to-end test creates and drops a database named `jobpulse_test`; it never touches your real data.

---

## 15. Known Limitations

- Job APIs expose **current** listings, so historical trends only accumulate from when the pipeline starts (HN archives excepted).
- Adzuna salaries are frequently estimated, not posted; flagged but still noisy.
- Exact-hash dedupe misses reworded reposts.
- Skill dictionary needs periodic updates; the discovery tier produces candidates that require review.
- Location parsing only knows the cities, states and countries listed in `config/locations.yml`; others stay NULL (many postings give no city at all, so salary-by-city rests on fewer postings than the total).
- HN postings are free text; headers are parsed heuristically (see 7.3). About 1 in 9 comments on the first real run was not a posting and was rejected and counted; a few free-form posts may still be missed.
- Adzuna returns a ~500-character description snippet, so fewer skills are found for Adzuna than for RemoteOK or HN. On the first real run about 4 in 10 tech postings had no skill, mostly Adzuna. Skill-share charts are therefore most reliable on RemoteOK and HN; the Adzuna snippet cap is a source limit, not a bug.
- A static FX table ignores currency movement within a month.
- **Salary data is thin:** on the first real run only about 12% of tech postings had a salary (Adzuna 12%, RemoteOK 42%, HN 0% before HN salary parsing). HN salaries are parsed from the header only for explicit ranges (`$120-160k`, `£50,000 - £60,000`, `200k - 325k`); a range with a `k` but no currency is assumed USD, and "up to X" is ignored. Salary charts must be read together with `marts.salary_coverage`.
- **Source mix skews the skill charts:** HN (startup-heavy, US/Europe) and Adzuna India have different skill mixes, so charts should offer a source filter.
- Free API tiers cap volume, so coverage is a sample of the market, not the market.

---

## 16. Roadmap

- Fuzzy/embedding-based cross-source dedupe.
- dbt for the marts layer.
- SCD Type 2 for company attributes.
- More sources (additional APIs, or compliant scrapers).
- Cloud deployment (managed Postgres + Airflow on a small VM).
- Skill-demand forecasting.

---

## 17. Implementation Status

| Area | Status |
|---|---|
| Docker stack, schema, marts views | done, tested against Postgres 16 |
| Extractors: RemoteOK, Adzuna | done, verified live (100 and 200 records) |
| Extractor: HN "Who is hiring" | done, verified live (236 comments) |
| Staging, transforms, skills (2 tiers), warehouse upserts, duplicate marking | done, 70 tests |
| Quality gates (extract / staging / load) + persisted results | done |
| Airflow DAG with parallel extracts, gates, alerts | done; parse-checked, **first scheduled run is yours to watch** |
| Great Expectations suite | optional module, off by default |
| Metabase dashboard | **you build the charts** (see docs/LEARNING_GUIDE.md, "Dashboard") |
| README stats, skill precision/recall, demo GIF | **after you have a few days of data** |

---

## 18. Resume Bullets

- Built an Airflow-orchestrated ETL pipeline ingesting **N postings/day from 3 sources** (REST APIs and free-text HN threads) into a **Postgres star schema** with a skill bridge table, serving a Metabase dashboard on skill demand and salary trends.
- Engineered **idempotent, incremental loads** (`ON CONFLICT` upserts, transactional per-source loads, run-date-parameterized DAG with backfill), verified with zero duplicates across repeated runs.
- Implemented **data-quality gates** (Great Expectations + SQL assertions) and failure alerting, plus **cross-source dedupe** that removed **Y%** of duplicate postings.
- Developed a two-tier **skill-extraction pipeline** (spaCy dictionary matcher + NLP expansion) reaching **P/R of _/_** on a hand-labeled sample.
- Containerized the full stack with Docker Compose for one-command reproducibility.

---

## License and Attribution

MIT. Job data courtesy of Adzuna, RemoteOK (attribution required), and Hacker News.
