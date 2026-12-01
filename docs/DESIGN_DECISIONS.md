# Design Decisions and Alternatives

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
- **Why:** Simple for analysts, fast aggregations, and the standard interview-expected model. Facts and dimensions map cleanly to the questions in the README's "Project Goals".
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
- **Trade-off:** Exact hash misses reworded duplicates. Fuzzy matching is listed in the README roadmap.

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
