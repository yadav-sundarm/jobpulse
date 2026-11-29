-- Idempotent upgrades for databases created by an earlier version of 03_fact_bridge.sql.
-- Safe to run on a fresh database too (everything is IF NOT EXISTS).
ALTER TABLE dw.fact_postings ADD COLUMN IF NOT EXISTS is_tech      BOOLEAN NOT NULL DEFAULT TRUE;
ALTER TABLE dw.fact_postings ADD COLUMN IF NOT EXISTS is_duplicate BOOLEAN NOT NULL DEFAULT FALSE;
