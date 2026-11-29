CREATE INDEX IF NOT EXISTS ix_fact_hash        ON dw.fact_postings (content_hash);
CREATE INDEX IF NOT EXISTS ix_fact_company     ON dw.fact_postings (company_key);
CREATE INDEX IF NOT EXISTS ix_fact_location    ON dw.fact_postings (location_key);
CREATE INDEX IF NOT EXISTS ix_fact_posted      ON dw.fact_postings (posted_date_key);
CREATE INDEX IF NOT EXISTS ix_fact_seen_range  ON dw.fact_postings (first_seen_date_key, last_seen_date_key);
CREATE INDEX IF NOT EXISTS ix_bridge_skill     ON dw.bridge_posting_skill (skill_key);
CREATE INDEX IF NOT EXISTS ix_quality_run      ON dw.quality_results (run_date, stage);
CREATE INDEX IF NOT EXISTS ix_rejects_run      ON staging.rejects (run_date, source);
CREATE INDEX IF NOT EXISTS ix_fact_flags ON dw.fact_postings (is_duplicate, is_tech);
