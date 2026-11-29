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
| NLP | spaCy (PhraseMatcher, then NER/embedding stretch tier) |
| Warehouse | PostgreSQL 16 |
| Orchestration | Apache Airflow 2.x (LocalExecutor) |
| Data quality | Great Expectations + SQL assertions |
| BI | Metabase |
| Packaging | Docker + Docker Compose |
| Testing | pytest |
| Config/secrets | `.env` + YAML config |

---

## 4. Repository Structure

```
jobpulse/
├── docker-compose.yml
├── docker/                    # airflow Dockerfile, postgres init script
├── Makefile                   # make up / down / psql / test
├── requirements.txt
├── .env.example
├── README.md
├── config/
│   ├── sources.yml            # endpoints, params, rate limits per source
│   ├── skills.yml             # skill dictionary: name, aliases, category
│   └── locations.yml          # city/alias mapping, currency rates
├── dags/
│   └── jobpulse_daily.py      # the single DAG (TaskFlow API)
├── src/jobpulse/
│   ├── extract/
│   │   ├── base.py            # abstract Extractor
│   │   ├── adzuna.py
│   │   ├── remoteok.py
│   │   └── hn_hiring.py
│   ├── transform/
│   │   ├── clean.py           # text cleaning, dedupe, type coercion
│   │   ├── salary.py          # parsing, currency conversion
│   │   ├── location.py        # city normalization, remote detection
│   │   └── skills.py          # dictionary + NLP skill extraction
│   ├── load/
│   │   ├── staging.py
│   │   └── warehouse.py       # upserts into dim/fact/bridge
│   ├── quality/
│   │   ├── expectations/      # Great Expectations suites
│   │   └── checks.sql         # plain SQL assertions
│   └── utils/ (db.py, logging.py, dates.py)
├── sql/
│   ├── 01_schemas.sql
│   ├── 02_dimensions.sql
│   ├── 03_fact_bridge.sql
│   ├── 04_indexes.sql
│   └── 05_marts_views.sql
├── scripts/
│   ├── backfill.py            # python scripts/backfill.py --start 2026-11-01 --end 2026-11-07
│   └── seed_dim_date.py
├── tests/
├── data/raw/                  # gitignored
└── docs/                      # architecture diagram, dashboard screenshots, demo GIF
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

- `marts.skill_demand_daily`: skill, date, posting count, share of postings
- `marts.salary_by_city_role`: median/p25/p75 salary by city and seniority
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
   - Within source: on `(source, source_posting_id)`.
   - Across sources: `content_hash = sha256(normalized_title + company_norm + city)`; the same job reposted on two boards is counted once, keeping the richest record.
6. **Skills:** see section 8.

### 7.4 Load
- Dimensions first (`INSERT ... ON CONFLICT DO NOTHING` / `DO UPDATE`), then fact, then bridge.
- Fact upsert:

```sql
INSERT INTO dw.fact_postings (...)
VALUES (...)
ON CONFLICT (source_key, source_posting_id) DO UPDATE
SET last_seen_date_key = EXCLUDED.last_seen_date_key,
    salary_min_usd     = COALESCE(EXCLUDED.salary_min_usd, dw.fact_postings.salary_min_usd),
    description        = EXCLUDED.description;
```
- Bridge rows for a re-processed posting are deleted and re-inserted inside the same transaction.
- The whole load runs in **one transaction per source per run date**: it either fully succeeds or fully rolls back.

### 7.5 Quality gate
- Runs after load. A failed check fails the DAG run and fires an alert. See section 10.

---

## 8. Skill Extraction (NLP)

Two tiers, so the pipeline works on day 3 and gets smarter by day 6.

**Tier 1: Dictionary matcher (baseline, always on)**
- `config/skills.yml` holds ~150 canonical skills with aliases (`postgres`, `postgresql`, `psql` map to `postgresql`).
- spaCy `PhraseMatcher` on lowercased, lemmatized tokens.
- Handles tricky tokens: `C++`, `C#`, `.NET`, `Node.js`, and ambiguous words like `Go` or `R` (require context such as nearby "programming", "language", or tech-stack sections).
- Confidence = 1.0, method = `dictionary`.

**Tier 2: NLP expansion (stretch, switchable by config)**
- spaCy NER / a skill-extraction model over sentences in "Requirements" or "Qualifications" sections to discover skills **not** in the dictionary.
- Candidates are embedded and matched to the nearest canonical skill by cosine similarity above a threshold; unmatched candidates go to a `skill_candidates` review table instead of polluting `dim_skill`.
- Confidence = similarity score, method = `ner` or `embedding`.

**Evaluation.** Hand-label ~50 postings, then report precision/recall for each tier in the README. This single table is a strong interview talking point.

| Tier | Precision | Recall |
|---|---|---|
| Dictionary | _fill in_ | _fill in_ |
| Dictionary + NLP | _fill in_ | _fill in_ |

---

## 9. Orchestration (Airflow)

**One DAG, `jobpulse_daily`**, scheduled `@daily`, `catchup=True` for backfills, `max_active_runs=1`.

```
start
  ├── extract_adzuna ──┐
  ├── extract_remoteok ├──> stage_all ──> transform ──> load_warehouse ──> quality_checks ──> refresh_marts ──> end
  └── extract_hn ──────┘
```

- Extract tasks run in **parallel**; one source failing does not block the others from being extracted, but downstream tasks use `trigger_rule="all_done"` plus a check that at least 2 of 3 sources succeeded, so a single flaky source degrades gracefully instead of killing the day.
- `retries=3`, exponential backoff, `retry_exponential_backoff=True`.
- `on_failure_callback` sends an email/Slack webhook alert.
- Tasks take `{{ ds }}` (logical date) as the only time input, which makes every task deterministic and replayable.
- Heavy data never goes through XCom; tasks pass **file paths and row counts** only.
- Backfill: `airflow dags backfill -s 2026-11-01 -e 2026-11-07 jobpulse_daily` or `scripts/backfill.py`.

> **Note on backfills:** Adzuna/RemoteOK return *current* listings, not historical ones. "Backfill" here re-processes stored raw files or re-runs transform/load for past dates; true historical API backfill is only possible for HN (monthly threads are archived). See [Known Limitations](#15-known-limitations).

---

## 10. Data Quality

Checks run at three points:

| Stage | Check | Tool | On failure |
|---|---|---|---|
| After extract | HTTP success, non-empty payload, row count within ±50% of the 7-day average | Python | Retry, then fail task |
| After staging | Schema/dtype validation, required fields non-null, reject rate < 5% | Great Expectations | Fail run |
| After load | No duplicate `(source, source_posting_id)`; no orphan foreign keys; salary_min <= salary_max; posted date not in the future; fact row count >= previous day's active count x 0.5 | SQL assertions | Fail run + alert |

Results are persisted to `dw.quality_results` (check name, run date, status, value), which also powers a "pipeline health" dashboard tab.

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

### D17. Dictionary-first skill extraction, NLP as a second tier
- **Why:** A curated dictionary is fast, deterministic, explainable, and measurable. NLP then adds *recall* on unseen skills with confidence scores and a review queue.
- **Alternatives:** Regex only (brittle on `C++`, `Go`), LLM-based extraction (high accuracy and flexible, but per-posting cost, latency, nondeterminism), pretrained skill-NER models (good but dependent on model quality and licensing), TF-IDF keyword extraction (finds frequent terms, not necessarily skills).
- **Trade-off:** Dictionary needs maintenance; NLP tier adds dependencies and needs evaluation.

### D18. Salary normalization to USD with a static rate table
- **Why:** Comparisons across sources and countries need one currency; a versioned monthly rate table keeps runs deterministic.
- **Alternatives:** Live FX API (more accurate, adds a dependency and makes reruns non-reproducible), keep local currency (no cross-country comparison).
- **Also:** `salary_is_estimated` flags Adzuna's modeled salaries so they are not mixed silently with posted salaries.

### D19. Great Expectations plus plain SQL checks
- **Why:** Great Expectations gives declarative, reportable batch validation (a recognizable tool); SQL assertions cover relational integrity checks that are easiest to write in SQL.
- **Alternatives:** Pandera (lightweight DataFrame schemas), dbt tests (excellent if dbt is adopted), Soda Core (YAML-based checks), custom asserts only (fast to write, little reporting).
- **Trade-off:** Great Expectations has a learning curve and verbose config.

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
# trigger today's run
docker compose exec airflow airflow dags trigger jobpulse_daily

# backfill a date range
python scripts/backfill.py --start 2026-11-01 --end 2026-11-07
```

**Run an extractor by hand** (writes to `data/raw/<source>/<date>/`)
```bash
docker compose exec airflow-scheduler python -m jobpulse.extract.cli remoteok --date 2026-11-28
docker compose exec airflow-scheduler python -m jobpulse.extract.cli adzuna   --date 2026-11-28
```

**Verify idempotency**
```bash
python scripts/backfill.py --start 2026-11-27 --end 2026-11-27   # run twice
docker compose exec postgres psql -U jobpulse -c \
  "SELECT source_key, source_posting_id, COUNT(*) FROM dw.fact_postings GROUP BY 1,2 HAVING COUNT(*) > 1;"
# expected: 0 rows
```

---

## 14. Testing

- **Unit tests:** salary parser, location normalizer, skill matcher (including `C++`, `Go`, `R` edge cases), hash dedupe.
- **Contract tests:** each extractor against saved sample payloads (no network).
- **Integration test:** run the load twice against a test Postgres and assert identical row counts (idempotency).
- **Data quality tests:** run on fixture data containing intentionally bad rows to confirm checks fail.

```bash
pytest -q
```

---

## 15. Known Limitations

- Job APIs expose **current** listings, so historical trends only accumulate from when the pipeline starts (HN archives excepted).
- Adzuna salaries are frequently estimated, not posted; flagged but still noisy.
- Exact-hash dedupe misses reworded reposts.
- Skill dictionary needs periodic updates; the NLP tier produces candidates that require review.
- A static FX table ignores currency movement within a month.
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

## 17. 7-Day Build Plan

Full scope in a week is aggressive, so the plan is sequenced to keep a working end-to-end pipeline from day 3 and layer the rest on top.

| Day | Focus | Done when |
|---|---|---|
| 1 | Repo, Docker Compose (Postgres), Adzuna and RemoteOK extractors, raw JSON layer | Both sources write raw files for a date |
| 2 | HN extractor, schema DDL, staging load, clean/location/salary transforms | Staging tables populated for all 3 sources |
| 3 | Dedupe, dictionary skill extraction, warehouse upserts | **End-to-end run works; second run adds 0 duplicates** |
| 4 | Airflow DAG (parallel extracts, retries, alerts, `{{ ds }}`), backfill script | DAG green in the UI; backfill works |
| 5 | Data quality (Great Expectations + SQL), `quality_results` table, reject handling | A deliberately bad file fails the run |
| 6 | NLP tier, skill evaluation table, marts views, Metabase dashboard | 4 dashboard tabs live |
| 7 | pytest suite, README stats, screenshots, demo GIF, cleanup | Fresh clone runs with `docker compose up` |

**Risk order (most likely to slip):** Airflow setup, the NLP tier, Great Expectations config. If any slips, the pipeline from day 3 still stands, and the README should record what remains in progress rather than overstate it.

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
