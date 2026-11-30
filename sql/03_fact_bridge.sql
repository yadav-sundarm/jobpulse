CREATE TABLE IF NOT EXISTS dw.fact_postings (
  posting_key         BIGSERIAL PRIMARY KEY,
  source_key          SMALLINT NOT NULL REFERENCES dw.dim_source,
  source_posting_id   TEXT NOT NULL,
  content_hash        CHAR(64) NOT NULL,    -- sha256(title_norm|company_norm|city)
  company_key         INT REFERENCES dw.dim_company,
  location_key        INT REFERENCES dw.dim_location,
  posted_date_key     INT REFERENCES dw.dim_date,
  first_seen_date_key INT NOT NULL REFERENCES dw.dim_date,
  last_seen_date_key  INT NOT NULL REFERENCES dw.dim_date,
  title               TEXT NOT NULL,
  title_norm          TEXT,
  seniority           TEXT,                 -- intern / junior / mid / senior / lead
  employment_type     TEXT,
  salary_min_usd      NUMERIC(12,2),
  salary_max_usd      NUMERIC(12,2),
  salary_is_estimated BOOLEAN,
  description         TEXT,
  url                 TEXT,
  is_tech             BOOLEAN NOT NULL DEFAULT TRUE,   -- FALSE for e.g. sales / non-tech ads
  is_duplicate        BOOLEAN NOT NULL DEFAULT FALSE,  -- same job already seen (same content_hash)
  CONSTRAINT uq_fact_source_posting UNIQUE (source_key, source_posting_id),
  CONSTRAINT ck_salary_order CHECK (salary_min_usd IS NULL OR salary_max_usd IS NULL
                                    OR salary_min_usd <= salary_max_usd)
);

CREATE TABLE IF NOT EXISTS dw.bridge_posting_skill (
  posting_key       BIGINT NOT NULL REFERENCES dw.fact_postings ON DELETE CASCADE,
  skill_key         INT    NOT NULL REFERENCES dw.dim_skill,
  extraction_method TEXT   NOT NULL,        -- dictionary | fuzzy
  confidence        REAL,
  PRIMARY KEY (posting_key, skill_key)
);

-- Skills the NLP tier found that are not in the dictionary (review queue)
CREATE TABLE IF NOT EXISTS dw.skill_candidates (
  candidate_text TEXT PRIMARY KEY,
  nearest_skill  TEXT,
  similarity     REAL,
  occurrences    INT NOT NULL DEFAULT 1,
  first_seen     DATE NOT NULL DEFAULT CURRENT_DATE
);

-- Which postings mention each candidate (occurrences are COUNTed from here, so re-runs are idempotent)
CREATE TABLE IF NOT EXISTS dw.skill_candidate_postings (
  candidate_text TEXT   NOT NULL REFERENCES dw.skill_candidates ON DELETE CASCADE,
  posting_key    BIGINT NOT NULL REFERENCES dw.fact_postings ON DELETE CASCADE,
  PRIMARY KEY (candidate_text, posting_key)
);

-- Output of every data-quality check
CREATE TABLE IF NOT EXISTS dw.quality_results (
  id          BIGSERIAL PRIMARY KEY,
  run_date    DATE NOT NULL,
  stage       TEXT NOT NULL,                -- extract | staging | load
  check_name  TEXT NOT NULL,
  status      TEXT NOT NULL CHECK (status IN ('pass', 'fail', 'warn')),
  observed    NUMERIC,
  details     TEXT,
  checked_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Staging: one typed row per source posting per run date
CREATE TABLE IF NOT EXISTS staging.postings (
  run_date            DATE NOT NULL,
  source              TEXT NOT NULL,
  source_posting_id   TEXT NOT NULL,
  title               TEXT,
  company             TEXT,
  location_raw        TEXT,
  description         TEXT,
  salary_min          NUMERIC,
  salary_max          NUMERIC,
  salary_currency     TEXT,
  salary_period       TEXT,                 -- year | month | hour
  salary_is_estimated BOOLEAN,
  posted_at           TIMESTAMPTZ,
  url                 TEXT,
  tags                JSONB,
  fetched_at          TIMESTAMPTZ,
  loaded_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (run_date, source, source_posting_id)
);

-- Rows that could not be parsed; counted by the quality gate, never silently dropped
CREATE TABLE IF NOT EXISTS staging.rejects (
  id         BIGSERIAL PRIMARY KEY,
  run_date   DATE NOT NULL,
  source     TEXT NOT NULL,
  reason     TEXT NOT NULL,
  payload    JSONB,
  rejected_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
