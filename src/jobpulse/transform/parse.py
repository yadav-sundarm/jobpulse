"""Raw source payloads -> typed staging rows. Rows that cannot be parsed become rejects (never dropped silently)."""
from __future__ import annotations
import json
from datetime import date
from pathlib import Path

from jobpulse.transform.clean import strip_html
from jobpulse.utils.config import data_dir, load_yaml
from jobpulse.utils.dates import to_date


def read_raw_pages(source: str, run_date) -> list[dict]:
    folder: Path = data_dir() / "raw" / source / to_date(run_date).isoformat()
    return [json.loads(p.read_text(encoding="utf-8")) for p in sorted(folder.glob("page_*.json"))]


def _row(run_date: date, source: str, **kw) -> dict:
    base = {"run_date": run_date, "source": source, "source_posting_id": None, "title": None, "company": None,
            "location_raw": None, "description": None, "salary_min": None, "salary_max": None,
            "salary_currency": None, "salary_period": None, "salary_is_estimated": None,
            "posted_at": None, "url": None, "tags": [], "fetched_at": None}
    base.update(kw)
    return base


def _reject(run_date, source, reason, payload) -> dict:
    return {"run_date": run_date, "source": source, "reason": reason, "payload": payload}


def _zero_to_none(v):
    try:
        return v if v and float(v) > 0 else None
    except (TypeError, ValueError):
        return None


def parse_remoteok(pages: list[dict], run_date) -> tuple[list[dict], list[dict]]:
    run_date = to_date(run_date)
    rows, rejects = {}, []
    for page in pages:
        for item in page.get("items", []):
            if not isinstance(item, dict) or "legal" in item and "id" not in item:
                continue  # first element is the attribution notice, not a posting
            if not item.get("id") or not item.get("position"):
                rejects.append(_reject(run_date, "remoteok", "missing id or position", item))
                continue
            rows[str(item["id"])] = _row(
                run_date, "remoteok", source_posting_id=str(item["id"]), title=item["position"],
                company=item.get("company"), location_raw=item.get("location") or None,
                description=item.get("description"),
                salary_min=_zero_to_none(item.get("salary_min")), salary_max=_zero_to_none(item.get("salary_max")),
                salary_currency="USD", salary_period="year", salary_is_estimated=False,
                posted_at=item.get("date"), url=item.get("url") or item.get("apply_url"),
                tags=[str(t) for t in item.get("tags", [])])
    return list(rows.values()), rejects


def parse_adzuna(pages: list[dict], run_date) -> tuple[list[dict], list[dict]]:
    run_date = to_date(run_date)
    fx_meta = load_yaml("locations.yml")["adzuna_countries"]
    rows, rejects = {}, []
    for page in pages:
        currency = fx_meta.get(page.get("country", ""), {}).get("currency")
        for item in page.get("response", {}).get("results", []):
            if not item.get("id") or not item.get("title"):
                rejects.append(_reject(run_date, "adzuna", "missing id or title", item))
                continue
            loc = item.get("location") or {}
            area = loc.get("area") or []
            rows[str(item["id"])] = _row(
                run_date, "adzuna", source_posting_id=str(item["id"]), title=item["title"],
                company=(item.get("company") or {}).get("display_name"),
                location_raw=", ".join(area) if area else loc.get("display_name"),
                description=item.get("description"),
                salary_min=_zero_to_none(item.get("salary_min")), salary_max=_zero_to_none(item.get("salary_max")),
                salary_currency=currency, salary_period="year",
                salary_is_estimated=str(item.get("salary_is_predicted", "0")) == "1",
                posted_at=item.get("created"), url=item.get("redirect_url"),
                tags=[t for t in [(item.get("category") or {}).get("label"), item.get("contract_time")] if t])
    return list(rows.values()), rejects


def parse_hn(pages: list[dict], run_date) -> tuple[list[dict], list[dict]]:
    """HN comments are free text; convention is 'Company | Role | Location | ...' on the first line."""
    run_date = to_date(run_date)
    rows, rejects = {}, []
    for page in pages:
        for c in page.get("comments", []):
            text = strip_html(c.get("text"))
            if not c.get("id") or not text:
                rejects.append(_reject(run_date, "hn_hiring", "empty comment", c))
                continue
            header = text.split("\n", 1)[0]
            parts = [p.strip() for p in header.split("|") if p.strip()]
            if len(parts) < 2:
                rejects.append(_reject(run_date, "hn_hiring", "no 'Company | Role' header", {"id": c.get("id"), "head": header[:200]}))
                continue
            rows[str(c["id"])] = _row(
                run_date, "hn_hiring", source_posting_id=str(c["id"]), title=parts[1][:200], company=parts[0][:200],
                location_raw=" | ".join(parts[2:])[:300] or None, description=text,
                posted_at=c.get("created_at"), url=f"https://news.ycombinator.com/item?id={c['id']}", tags=[])
    return list(rows.values()), rejects


PARSERS = {"remoteok": parse_remoteok, "adzuna": parse_adzuna, "hn_hiring": parse_hn}
