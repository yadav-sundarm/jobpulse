"""Raw source payloads -> typed staging rows. Rows that cannot be parsed become rejects (never dropped silently)."""
from __future__ import annotations
import json
import re
from datetime import date
from pathlib import Path

from jobpulse.transform.clean import strip_html
from jobpulse.transform.salary import parse_salary_range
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


_URL = re.compile(r"https?://|www\.", re.I)
_ROLE_WORDS = re.compile(
    r"\b(?:engineer|developer|scientist|analyst|architect|designer|manager|lead|sre|devops|researcher|programmer|"
    r"specialist|consultant|administrator|director|founder|cto|qa|tester|sdet|technician|writer)s?\b", re.I)
_CLOSED = re.compile(r"^\W*(?:update|edit|closed)\b|no longer (?:taking|accepting)|has been filled|have been filled", re.I)
_FRAGMENT = re.compile(r"^\W*(?:apply(?: here)?|location|how to apply|email|contact|website|salary|remote)\s*:", re.I)
_HIRING_A = re.compile(r"^(?P<company>[A-Z][^|:()\n]{1,60}?)\s*(?:\([^)]*\))?\s*(?:is|are)\s+hiring\b\s*(?:an?\s+|for\s+)?(?P<role>[^.,\n]{3,150})")
_HIRING_B = re.compile(r"^(?P<company>[A-Z][\w .&']{1,40}?)\s+[-\u2013\u2014]\s+we\s+(?:are|'re|\u2019re)\s+(?:looking|hiring)", re.I)
_HIRING_C = re.compile(r"hiring\s+(?:for\s+)?(?P<role>[^,.\n]{3,80}?)\s+at\s+(?P<company>[A-Z][\w&.'-]+)")


def parse_hn_header(text: str) -> tuple[str | None, str | None, str | None, str | None]:
    """First line of a HN job comment -> (company, title, location_raw, reject_reason).

    Convention: 'Company | Role | Location | ...', but posters reorder fields (a URL or a location in the
    role slot). So the role is the first field that contains a role word and is not a URL; if none does, the
    title is 'Unspecified role' (skills are still found from the description). Posts without pipes are rescued
    when they read 'X is hiring ...'; updates, fragments and replies are rejected with distinct reasons."""
    header = text.split("\n", 1)[0]
    parts = [p.strip() for p in header.split("|") if p.strip()]
    if len(parts) >= 2:
        company, rest = parts[0], parts[1:]
        role_i = next((i for i, p in enumerate(rest) if not _URL.search(p) and _ROLE_WORDS.search(p)), None)
        title = rest[role_i] if role_i is not None else "Unspecified role"
        loc = [p for i, p in enumerate(rest) if i != role_i and not _URL.search(p)]
        return company[:200], title[:200], (" | ".join(loc)[:300] or None), None
    if _CLOSED.search(header):
        return None, None, None, "update or closed notice"
    if _FRAGMENT.search(header):
        return None, None, None, "fragment (not a posting)"
    for pattern, role_default in ((_HIRING_A, None), (_HIRING_B, "Multiple roles"), (_HIRING_C, None)):
        m = pattern.search(header)
        if m and m.group("company").strip().lower() not in {"we", "i", "they", "it", "our"}:
            role = (m.groupdict().get("role") or role_default or "Unspecified role").strip()
            return m.group("company").strip()[:200], role[:200], header[:300], None
    return None, None, None, "no recognisable header"


def parse_hn(pages: list[dict], run_date) -> tuple[list[dict], list[dict]]:
    """HN comments are free text; see parse_hn_header for the header conventions handled."""
    run_date = to_date(run_date)
    rows, rejects = {}, []
    for page in pages:
        for c in page.get("comments", []):
            text = strip_html(c.get("text"))
            if not c.get("id") or not text:
                rejects.append(_reject(run_date, "hn_hiring", "empty comment", c))
                continue
            company, title, location_raw, reason = parse_hn_header(text)
            if reason:
                rejects.append(_reject(run_date, "hn_hiring", reason, {"id": c.get("id"), "head": text.split("\n", 1)[0][:200]}))
                continue
            pay = parse_salary_range(text[:600])  # header and the first lines only: pay is stated up front
            salary = ({"salary_min": pay[0], "salary_max": pay[1], "salary_currency": pay[2],
                       "salary_period": pay[3], "salary_is_estimated": False} if pay else {})
            rows[str(c["id"])] = _row(
                run_date, "hn_hiring", source_posting_id=str(c["id"]), title=title, company=company,
                location_raw=location_raw, description=text, posted_at=c.get("created_at"),
                url=f"https://news.ycombinator.com/item?id={c['id']}", tags=[], **salary)
    return list(rows.values()), rejects


PARSERS = {"remoteok": parse_remoteok, "adzuna": parse_adzuna, "hn_hiring": parse_hn}
