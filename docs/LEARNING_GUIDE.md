# JobPulse Learning Guide

Read this after the code is running. It explains **what each piece is, where it lives, and one experiment you can
run to see it work**. Do the experiments; they teach more than reading.

---

## 1. The 60-second picture

Think of a restaurant kitchen:

| Kitchen | Pipeline | Where |
|---|---|---|
| Delivery dock: boxes arrive exactly as the supplier sent them | **Extract**: save API answers untouched | `src/jobpulse/extract/`, `data/raw/` |
| Prep station: wash, peel, sort into containers | **Transform**: clean, normalise, find skills | `src/jobpulse/transform/` |
| Pantry with labelled shelves | **Load**: put into database tables | `src/jobpulse/load/`, `sql/` |
| Head chef checking quality before service | **Quality gates** | `src/jobpulse/quality/` |
| Menu board customers read | **Dashboard** (Metabase) | `sql/06_marts_views.sql` |
| The shift manager who starts everything on time and re-tries failures | **Airflow** | `dags/jobpulse_daily.py` |

ETL = Extract, Transform, Load. That is the whole idea; everything else is doing it **reliably**.

---

## 2. One job ad's journey (real data)

Two real ads from your own files:

| What we want | RemoteOK | Adzuna |
|---|---|---|
| ID | `id: "1138257"` | `id: "5982634658"` |
| Title | `position` | `title` |
| Company | `company` | `company.display_name` (nested) |
| Location | `location: ""` (empty) | `location.display_name: "India"` |
| Salary | `0` to `0` (means "not given") | `300000` to `550000` (INR per year) |
| Description | HTML (`<p><strong>...`) | plain text |

1. **Raw**: saved exactly as received in `data/raw/<source>/<date>/page_001.json`.
2. **Staging** (`transform/parse.py`): both become the same row shape in `staging.postings`. Bad rows go to `staging.rejects` (counted, never silently lost).
3. **Transform** (`transform/build.py`): strip HTML; salary `0` becomes NULL; INR becomes USD (300000 to 550000 INR is about $3,540 to $6,490); `India` becomes country India; skills found (`php`, `laravel`); the RemoteOK sales ad is tagged **non tech** so `is_tech = false`.
4. **Load** (`load/warehouse.py`): one row in `dw.fact_postings`, linked to small tables for company, location, date and skills. Same job on two sites? Flagged `is_duplicate`.
5. **Dashboard** (`marts.*` views): counts and medians, ignoring non-tech and duplicates.

---

## 3. Suggested reading order (about 90 minutes)

1. `config/skills.yml` (data, no code): how skills are described.
2. `src/jobpulse/extract/base.py`, then `remoteok.py`: the "fetch and save raw" pattern.
3. `src/jobpulse/extract/http.py`: retries and rate limiting.
4. `src/jobpulse/transform/parse.py`: raw to uniform rows.
5. `src/jobpulse/transform/{clean,salary,location}.py`: small, pure functions. Read the tests beside them in `tests/test_transforms.py`.
6. `src/jobpulse/transform/skills.py`: the most interesting file (regex rules, ambiguity, fuzzy discovery).
7. `sql/02_dimensions.sql`, `sql/03_fact_bridge.sql`: the star schema.
8. `src/jobpulse/load/warehouse.py`: the upsert (the idempotency heart).
9. `src/jobpulse/quality/checks.py`: the gates.
10. `src/jobpulse/pipeline.py`, then `dags/jobpulse_daily.py`: how it is all wired.

---

## 4. Concepts, one at a time

### Docker and containers
A container is a sealed mini-computer with the exact software a program needs. `docker-compose.yml` lists the
containers (Postgres, Airflow webserver, Airflow scheduler, Metabase) and how they connect. Why: "works on my
machine" becomes "works on every machine".
**Try it:** `docker compose ps`, then `docker compose logs airflow-scheduler --tail=20`.

### Postgres
The database. Data lives in **tables** (like spreadsheets with fixed columns). Schemas group tables:
`staging` (temporary landing), `dw` (the clean warehouse), `marts` (read-only views for charts).
**Try it:** `make psql`, then `\dt dw.*` and `SELECT * FROM dw.fact_postings LIMIT 3;`

### Star schema
One central **fact** table (one row per job posting) surrounded by small **dimension** tables (company, location,
date, source, skill). Why: charts become simple GROUP BYs, and a company name is stored once instead of 10,000 times.
Skills are many-to-many (a job has many skills; a skill is in many jobs), so a **bridge** table links them.
**Try it:**
```sql
SELECT c.company_display, f.title, s.skill_name
FROM dw.fact_postings f
JOIN dw.dim_company c USING (company_key)
JOIN dw.bridge_posting_skill b USING (posting_key)
JOIN dw.dim_skill s USING (skill_key) LIMIT 10;
```

### Idempotency (the most important idea here)
Idempotent = running something twice has the same result as once. We get it from an **upsert**:
`INSERT ... ON CONFLICT (source_key, source_posting_id) DO UPDATE ...` (insert if new, update if it exists), plus a
UNIQUE constraint that makes duplicates impossible. Why it matters: retries and re-runs are then always safe.
**Try it:** `make run-day DATE=2026-11-29` twice, then check the duplicate query in the README returns 0 rows.

### The raw layer
Saving API answers untouched means that if you fix a bug in the transform code, you can re-process history without
calling the API again. It also lets you inspect exactly what a source said.
**Try it:** `ls data/raw/*/*` and open one `page_001.json`.

### Airflow
A scheduler for pipelines. A **DAG** is the task list with dependencies (arrows). Airflow runs it every day,
retries failed tasks, keeps history, and shows it in a UI. `ds` is the logical date of the run; our tasks take only
`ds`, so any task can safely re-run for any date.
**Try it:** open http://localhost:8080, open `jobpulse_daily`, Graph view, trigger it, click a task, read its log.

### Quality gates
Checks that stop the pipeline when data looks wrong, instead of silently loading garbage: empty sources, volume
crashes, too many unparseable rows, duplicate keys, impossible salaries. Results are saved so you can chart them.
**Try it:** `SELECT * FROM marts.pipeline_health ORDER BY run_date DESC;`

### Backfill (and its honest limit)
Re-running for past dates. RemoteOK and Adzuna only ever show **current** jobs, so we never fetch them "as" an old
date (that would lie about when a job first appeared). HN threads are historical, so those backfill fully.

### Skill extraction
Tier 1: a dictionary matched with careful regexes (so `C++` works and `sql` does not match inside `mysql`).
Tier 2: fuzzy matching and a review queue for skills the dictionary does not know.
**Try it:** `SELECT * FROM marts.skill_candidates_review;` shows candidates seen in 2+ postings. Promote good ones into `skills.yml`, then re-run a day.

---

## 5. Experiments that teach the most

1. **Break a gate on purpose.** Set `JOBPULSE_MIN_SOURCES=3` in `.env`, run `docker compose up -d`, then
   `make run-day`. Read the failure message and `marts.pipeline_health`. Set it back.
2. **Add a skill.** Add `{name: laravel-nova, category: framework}` to `config/skills.yml`, run `make test`, then
   re-run a day and find it with SQL.
3. **Watch idempotency.** Count rows, run the same day twice, count again.
4. **Read a failure.** Temporarily put a wrong `ADZUNA_APP_KEY` in `.env`, run the Adzuna extract by hand, and read
   how the error is reported (a 4xx is not retried; a 5xx is).

---

## 6. Dashboard (Metabase)

1. `make up-bi` (adds Metabase; needs about 1 GB more RAM). Open http://localhost:3000 and create the admin account.
2. Add a database: **PostgreSQL**, host `postgres`, port `5432`, database `jobpulse`, your Postgres user and
   password. (Inside Docker the host is `postgres`, not `localhost`.)
3. In Admin settings, Databases, JobPulse, set "Schemas" to **Only these: marts** so you only see the chart-ready views.
4. Build these questions (New, Question, Raw data, JobPulse, marts):
   - **Top skills**: `Skill Demand By Source`. Summarize **Sum of Postings** by **Skill Name**, sort descending,
     limit 20, bar chart. Add filters **Category is not business / analytics / compliance** to keep to technical
     skills. Do NOT use `Skill Demand Daily` for this: it counts a posting once per active day, so summing it
     double-counts. Use that view only for trends.
   - **Skill trend**: `Skill Demand Daily`, **Postings** by **Full Date**, grouped by **Skill Name** (filter to 4-5
     skills), line chart. It needs several days of data before it shows a real trend.
   - **Salary by market**: `Salary By Market Seniority`, **Median Usd** by **Market**, colour by **Seniority**,
     bar chart. Add a table of `Salary Coverage` next to it so viewers see how small the sample is.
   - **Postings per day by source**: `Postings Per Day By Source`, **New Postings** by **Full Date**, grouped by
     **Source Name**, line chart.
5. Pipeline health: `marts.pipeline_health`, table filtered to `status != 'pass'`.
6. Put them on one dashboard and screenshot it for the README.

---

## 7. Questions you should be able to answer (interviews)

- **Why a star schema?** Simple fast aggregations; each fact stored once; dimensions reused.
- **How do you make a pipeline safe to re-run?** Upserts on a natural key, a UNIQUE constraint, deterministic
  inputs (`ds`), one transaction per load.
- **What happens if a source is down?** Retries with backoff; the extract gate tolerates missing sources down to
  `JOBPULSE_MIN_SOURCES`; an alert fires on failure.
- **How do you stop bad data reaching the dashboard?** Gates at three stages that fail the run; results persisted.
- **Why keep raw data?** Replay after a bug fix; debugging; audit.
- **Why not delete duplicates?** Flagging keeps history and is reversible if the rule changes.
- **What would you change at 100x the data?** Columnar warehouse (BigQuery/Snowflake), dbt for the SQL layer,
  Spark or Polars for heavy transforms, object storage for raw files.
- **What are the weak spots?** Exact-hash dedupe misses reworded reposts; Adzuna salaries are often estimates;
  location parsing knows only listed places; skill dictionary needs maintenance.

---

## 8. Glossary

**ETL** extract-transform-load. **DAG** directed acyclic graph: tasks plus dependencies. **Idempotent** safe to run
repeatedly. **Upsert** insert-or-update. **Fact / dimension** the measurements table / the descriptive tables.
**Bridge table** links two many-to-many entities. **Surrogate key** an auto-generated ID. **Natural key** an ID
from the real world (here: source + source posting id). **Staging** temporary landing area. **Mart** a ready-to-chart
view. **Backfill** processing past dates. **Container** a sealed program environment.
