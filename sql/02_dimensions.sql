CREATE TABLE IF NOT EXISTS dw.dim_date (
  date_key    INT PRIMARY KEY,              -- YYYYMMDD
  full_date   DATE NOT NULL UNIQUE,
  year        INT NOT NULL,
  month       INT NOT NULL,
  day         INT NOT NULL,
  iso_week    INT NOT NULL,
  day_of_week INT NOT NULL,                 -- 1=Mon .. 7=Sun
  is_weekend  BOOLEAN NOT NULL
);

INSERT INTO dw.dim_date
SELECT to_char(d, 'YYYYMMDD')::INT, d::DATE,
       EXTRACT(YEAR FROM d)::INT, EXTRACT(MONTH FROM d)::INT, EXTRACT(DAY FROM d)::INT,
       EXTRACT(WEEK FROM d)::INT, EXTRACT(ISODOW FROM d)::INT,
       EXTRACT(ISODOW FROM d) IN (6, 7)
FROM generate_series('2024-01-01'::DATE, '2030-12-31'::DATE, INTERVAL '1 day') AS g(d)
ON CONFLICT (date_key) DO NOTHING;

CREATE TABLE IF NOT EXISTS dw.dim_source (
  source_key  SMALLSERIAL PRIMARY KEY,
  source_name TEXT NOT NULL UNIQUE
);
INSERT INTO dw.dim_source (source_name) VALUES ('adzuna'), ('remoteok'), ('hn_hiring')
ON CONFLICT (source_name) DO NOTHING;

CREATE TABLE IF NOT EXISTS dw.dim_company (
  company_key     SERIAL PRIMARY KEY,
  company_norm    TEXT NOT NULL UNIQUE,     -- lowercased, suffix-stripped
  company_display TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dw.dim_location (
  location_key SERIAL PRIMARY KEY,
  city         TEXT,
  state        TEXT,
  country      TEXT,
  is_remote    BOOLEAN NOT NULL DEFAULT FALSE
);
-- NULL-safe uniqueness (plain UNIQUE treats NULLs as distinct)
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_location
  ON dw.dim_location (COALESCE(city, ''), COALESCE(state, ''), COALESCE(country, ''), is_remote);

CREATE TABLE IF NOT EXISTS dw.dim_skill (
  skill_key  SERIAL PRIMARY KEY,
  skill_name TEXT NOT NULL UNIQUE,          -- canonical, e.g. 'postgresql'
  category   TEXT                           -- language / framework / database / cloud / tool / concept
);
