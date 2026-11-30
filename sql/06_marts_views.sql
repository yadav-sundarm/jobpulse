-- Marts only count postings that are tech-relevant and not duplicates.
-- A posting counts as "active" on every date between first_seen and last_seen.
CREATE OR REPLACE VIEW marts.skill_demand_daily AS
WITH active AS (
  SELECT d.full_date, f.posting_key
  FROM dw.fact_postings f
  JOIN dw.dim_date d ON d.date_key BETWEEN f.first_seen_date_key AND f.last_seen_date_key
  WHERE f.is_tech AND NOT f.is_duplicate
),
totals AS (
  SELECT full_date, COUNT(*) AS total_active FROM active GROUP BY full_date
)
SELECT a.full_date,
       s.skill_name,
       s.category,
       COUNT(DISTINCT a.posting_key)                                    AS postings,
       ROUND(100.0 * COUNT(DISTINCT a.posting_key) / t.total_active, 2) AS pct_of_active
FROM active a
JOIN dw.bridge_posting_skill b ON b.posting_key = a.posting_key
JOIN dw.dim_skill s            ON s.skill_key  = b.skill_key
JOIN totals t                  ON t.full_date  = a.full_date
GROUP BY a.full_date, s.skill_name, s.category, t.total_active;

CREATE OR REPLACE VIEW marts.salary_by_city_role AS
SELECT l.city,
       f.seniority,
       COUNT(*) AS postings_with_salary,
       percentile_cont(0.25) WITHIN GROUP (ORDER BY (f.salary_min_usd + f.salary_max_usd) / 2) AS p25_usd,
       percentile_cont(0.50) WITHIN GROUP (ORDER BY (f.salary_min_usd + f.salary_max_usd) / 2) AS median_usd,
       percentile_cont(0.75) WITHIN GROUP (ORDER BY (f.salary_min_usd + f.salary_max_usd) / 2) AS p75_usd
FROM dw.fact_postings f
JOIN dw.dim_location l ON l.location_key = f.location_key
WHERE f.salary_min_usd IS NOT NULL AND f.salary_max_usd IS NOT NULL AND l.city IS NOT NULL
  AND f.is_tech AND NOT f.is_duplicate
GROUP BY l.city, f.seniority
HAVING COUNT(*) >= 3;   -- groups of 1-2 postings say nothing, so they are hidden

CREATE OR REPLACE VIEW marts.top_companies AS
SELECT c.company_display,
       COUNT(DISTINCT f.posting_key)  AS postings,
       COUNT(DISTINCT b.skill_key)    AS distinct_skills
FROM dw.fact_postings f
JOIN dw.dim_company c ON c.company_key = f.company_key
LEFT JOIN dw.bridge_posting_skill b ON b.posting_key = f.posting_key
WHERE f.is_tech AND NOT f.is_duplicate
GROUP BY c.company_display;

CREATE OR REPLACE VIEW marts.remote_share_weekly AS
SELECT d.year, d.iso_week,
       COUNT(*) AS postings,
       ROUND(100.0 * AVG(CASE WHEN l.is_remote THEN 1 ELSE 0 END), 2) AS pct_remote
FROM dw.fact_postings f
JOIN dw.dim_date d     ON d.date_key = f.first_seen_date_key
JOIN dw.dim_location l ON l.location_key = f.location_key
WHERE f.is_tech AND NOT f.is_duplicate
GROUP BY d.year, d.iso_week;

CREATE OR REPLACE VIEW marts.postings_per_day_by_source AS
SELECT d.full_date, s.source_name, COUNT(*) AS new_postings
FROM dw.fact_postings f
JOIN dw.dim_date d   ON d.date_key = f.first_seen_date_key
JOIN dw.dim_source s ON s.source_key = f.source_key
WHERE f.is_tech AND NOT f.is_duplicate
GROUP BY d.full_date, s.source_name;

-- Pipeline Health tab: latest result per (run_date, stage, check)
CREATE OR REPLACE VIEW marts.pipeline_health AS
SELECT DISTINCT ON (run_date, stage, check_name)
       run_date, stage, check_name, status, observed, details, checked_at
FROM dw.quality_results
ORDER BY run_date, stage, check_name, checked_at DESC;

-- Review queue: candidates seen in 2+ postings are the ones worth promoting into config/skills.yml
CREATE OR REPLACE VIEW marts.skill_candidates_review AS
SELECT candidate_text, occurrences, nearest_skill, similarity
FROM dw.skill_candidates
WHERE occurrences >= 2
ORDER BY occurrences DESC, candidate_text;

-- Salary by market (Remote / country) and seniority: coarser than city, so it has enough postings to mean something
CREATE OR REPLACE VIEW marts.salary_by_market_seniority AS
SELECT CASE WHEN l.is_remote THEN 'Remote' WHEN l.country IS NOT NULL THEN l.country ELSE 'Unknown' END AS market,
       f.seniority,
       COUNT(*) AS postings_with_salary,
       percentile_cont(0.25) WITHIN GROUP (ORDER BY (f.salary_min_usd + f.salary_max_usd) / 2) AS p25_usd,
       percentile_cont(0.50) WITHIN GROUP (ORDER BY (f.salary_min_usd + f.salary_max_usd) / 2) AS median_usd,
       percentile_cont(0.75) WITHIN GROUP (ORDER BY (f.salary_min_usd + f.salary_max_usd) / 2) AS p75_usd
FROM dw.fact_postings f
JOIN dw.dim_location l ON l.location_key = f.location_key
WHERE f.salary_min_usd IS NOT NULL AND f.salary_max_usd IS NOT NULL AND f.is_tech AND NOT f.is_duplicate
GROUP BY 1, 2
HAVING COUNT(*) >= 3;

-- How much salary data exists per source: put this next to any salary chart so readers see the sample size
CREATE OR REPLACE VIEW marts.salary_coverage AS
SELECT s.source_name,
       COUNT(*) AS postings,
       COUNT(*) FILTER (WHERE f.salary_min_usd IS NOT NULL) AS with_salary,
       ROUND(100.0 * COUNT(*) FILTER (WHERE f.salary_min_usd IS NOT NULL) / COUNT(*), 1) AS pct_with_salary
FROM dw.fact_postings f
JOIN dw.dim_source s ON s.source_key = f.source_key
WHERE f.is_tech AND NOT f.is_duplicate
GROUP BY s.source_name;

-- Skill demand by source for "top skills" charts. Each posting is counted ONCE (COUNT DISTINCT), so unlike
-- skill_demand_daily it can be summed safely across sources; use skill_demand_daily only for trends over time.
CREATE OR REPLACE VIEW marts.skill_demand_by_source AS
SELECT s.skill_name, s.category, src.source_name, COUNT(DISTINCT f.posting_key) AS postings
FROM dw.fact_postings f
JOIN dw.bridge_posting_skill b ON b.posting_key = f.posting_key
JOIN dw.dim_skill s            ON s.skill_key   = b.skill_key
JOIN dw.dim_source src         ON src.source_key = f.source_key
WHERE f.is_tech AND NOT f.is_duplicate
GROUP BY s.skill_name, s.category, src.source_name;
