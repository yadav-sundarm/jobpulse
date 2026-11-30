"""Staging rows -> warehouse-ready fact records (pure Python, no database access)."""
from __future__ import annotations
import os
from datetime import date, datetime

from jobpulse.transform import clean
from jobpulse.transform.location import LocationNormalizer
from jobpulse.transform.salary import normalize_salary
from jobpulse.transform.skills import SkillDiscovery, SkillExtractor
from jobpulse.utils.config import load_yaml

MAX_DESCRIPTION_CHARS = 20_000
# Skill categories that do not, on their own, make a posting "tech" (e.g. a sales ad that mentions Excel, GDPR or Salesforce)
NON_TECH_SIGNAL_CATEGORIES = {"analytics", "compliance", "business"}


def _posted_date(value) -> date | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).date()
    except ValueError:
        return None


class Builder:
    def __init__(self, nlp_tier: bool | None = None):
        locs = load_yaml("locations.yml")
        self.fx = {k: v for k, v in locs["fx_rates_to_usd"].items() if k != "as_of"}
        self.adzuna_countries = locs["adzuna_countries"]
        self.loc = LocationNormalizer(locs)
        self.skills = SkillExtractor()
        self.category = {sk["name"]: sk.get("category") for sk in self.skills.skills}
        if nlp_tier is None:
            nlp_tier = os.getenv("JOBPULSE_NLP_TIER", "on").lower() != "off"
        self.discovery = SkillDiscovery(self.skills) if nlp_tier else None

    def build(self, staging_rows: list[dict]) -> tuple[list[dict], list[tuple[str, str | None, float]]]:
        """Returns (fact_records, skill_candidates). One record per (source, source_posting_id)."""
        default_country = self.adzuna_countries.get(os.getenv("ADZUNA_COUNTRY", "in"), {}).get("country")
        records: dict[tuple[str, str], dict] = {}
        candidates: dict[str, tuple[str, str | None, float]] = {}
        for r in staging_rows:
            description = clean.strip_html(r.get("description"))
            tags = list(r.get("tags") or [])
            title_norm = clean.normalize_title(r["title"])
            company_norm = clean.normalize_company(r.get("company"))

            hits = self.skills.extract(f"{r['title']}\n{description}", tags)
            rec_candidates: list = []
            if self.discovery:
                exclude = set(company_norm.split()) | {company_norm} if company_norm else set()
                fuzzy, rec_candidates = self.discovery.discover(description, {h.skill for h in hits}, exclude)
                hits += fuzzy
                for text, nearest, sim in rec_candidates:
                    candidates[text] = (text, nearest, sim)

            location = self.loc.normalize(
                r.get("location_raw"), source=r["source"],
                default_country=default_country if r["source"] == "adzuna" else None, hint=r["title"])
            lo, hi = normalize_salary(r.get("salary_min"), r.get("salary_max"),
                                      r.get("salary_currency"), r.get("salary_period"), self.fx)
            rec = {
                "source": r["source"], "source_posting_id": r["source_posting_id"],
                "title": r["title"].strip(), "title_norm": title_norm,
                "company_display": (r.get("company") or "").strip() or None, "company_norm": company_norm,
                **location,
                "posted_date": _posted_date(r.get("posted_at")),
                "salary_min_usd": lo, "salary_max_usd": hi,
                "salary_is_estimated": r.get("salary_is_estimated") if lo is not None else None,
                "seniority": clean.infer_seniority(title_norm),
                "employment_type": clean.infer_employment_type(r["title"], tags),
                "description": description[:MAX_DESCRIPTION_CHARS], "url": r.get("url"),
                "is_tech": clean.looks_tech(title_norm, tags, any(
                    self.category.get(h.skill) not in NON_TECH_SIGNAL_CATEGORIES for h in hits)),
                "content_hash": clean.content_hash(title_norm, company_norm, location["city"]),
                "skills": [(h.skill, h.method, h.confidence) for h in hits],
                "candidates": rec_candidates,
            }
            key = (rec["source"], rec["source_posting_id"])
            prev = records.get(key)
            if prev is None or len(rec["description"]) > len(prev["description"]):
                records[key] = rec  # within-source dedupe: keep the richest copy
        return list(records.values()), list(candidates.values())
