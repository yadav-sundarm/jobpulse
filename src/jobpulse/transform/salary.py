"""Salary normalization: any currency/period -> annual USD, with sanity bounds."""
from __future__ import annotations
import re

PERIODS_PER_YEAR = {"year": 1, "annual": 1, "yearly": 1, "month": 12, "monthly": 12,
                    "week": 52, "day": 260, "hour": 2080, "hourly": 2080}
MIN_ANNUAL_USD, MAX_ANNUAL_USD = 1_000, 1_500_000  # outside this range = almost surely bad data


def _num(x) -> float | None:
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if v > 0 else None  # 0 means "not provided" in these feeds, never a real salary


def normalize_salary(salary_min, salary_max, currency: str | None, period: str | None,
                     fx_to_usd: dict) -> tuple[float | None, float | None]:
    lo, hi = _num(salary_min), _num(salary_max)
    if lo is None and hi is None:
        return None, None
    lo, hi = (lo if lo is not None else hi), (hi if hi is not None else lo)
    if lo > hi:
        lo, hi = hi, lo
    rate = fx_to_usd.get((currency or "").upper())
    per_year = PERIODS_PER_YEAR.get((period or "year").lower())
    if rate is None or per_year is None:
        return None, None
    lo_usd, hi_usd = lo * per_year * rate, hi * per_year * rate
    if not (MIN_ANNUAL_USD <= lo_usd <= MAX_ANNUAL_USD and MIN_ANNUAL_USD <= hi_usd <= MAX_ANNUAL_USD):
        return None, None
    return round(lo_usd, 2), round(hi_usd, 2)


# ---------------- salary ranges written in free text (used for HN) ----------------
_SYMBOL = {"$": "USD", "\u00a3": "GBP", "\u20ac": "EUR", "\u20b9": "INR"}
_CODE = r"USD|GBP|EUR|CAD|AUD|INR"
_NUM = r"(?:\d{1,3}(?:,\d{3})+|\d{2,3}(?:\.\d+)?|\d{4,6})"
_RANGE = re.compile(
    rf"(?P<c1>[$\u00a3\u20ac\u20b9]|{_CODE})?\s?(?P<a>{_NUM})\s?(?P<ka>[kK])?\s*(?:-|\u2013|\u2014|\bto\b)\s*"
    rf"(?P<c2>[$\u00a3\u20ac\u20b9]|{_CODE})?\s?(?P<b>{_NUM})\s?(?P<kb>[kK])?(?![\w%])", re.I)
_NOT_PAY = re.compile(r"^\W{0,3}(?:users?|customers?|arr|mrr|revenue|funding|raised|series|employees|people|stars|"
                      r"downloads|requests|rps|ms\b|years?|yrs?|yoe|months?\s+of|x\b)", re.I)
_PERIOD = (("hour", re.compile(r"/\s?(?:hr|hour)|per\s+hour|hourly", re.I)),
           ("month", re.compile(r"/\s?(?:mo|month)|per\s+month|monthly", re.I)))


def _amount(num: str, k: str | None) -> float:
    v = float(num.replace(",", ""))
    return v * 1000 if k else v


def parse_salary_range(text: str, default_currency: str = "USD") -> tuple[float, float, str, str] | None:
    """Find a pay RANGE in free text -> (min, max, currency, period), or None.

    Deliberately conservative (false pay figures are worse than missing ones): only ranges, and only when a
    currency symbol/code or a 'k' suffix proves it is money; skips years, headcounts and funding figures
    ('$20-30M', '10-20k users', '2020-2025'). '$120-160k' applies the k to both ends. With a 'k' but no
    currency the default currency is assumed (USD)."""
    for m in _RANGE.finditer(text or ""):
        c1, c2, ka, kb = m.group("c1"), m.group("c2"), m.group("ka"), m.group("kb")
        if not (c1 or c2 or ka or kb):
            continue  # a bare '5-10' is not money
        tail = (text or "")[m.end(): m.end() + 40]
        if _NOT_PAY.match(tail):
            continue
        ka = ka or (kb if float(m.group("a").replace(",", "")) < 1000 and kb else None)
        lo, hi = _amount(m.group("a"), ka), _amount(m.group("b"), kb)
        period = next((name for name, rx in _PERIOD if rx.search(tail)), "year")
        floor = {"year": 12_000, "month": 800, "hour": 8}[period]
        if not (floor <= lo < hi <= lo * 3):
            continue
        code = lambda c: (_SYMBOL.get(c) or c.upper()) if c else None  # noqa: E731
        return lo, hi, code(c1) or code(c2) or default_currency, period
    return None
