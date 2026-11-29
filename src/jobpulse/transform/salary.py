"""Salary normalization: any currency/period -> annual USD, with sanity bounds."""
from __future__ import annotations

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
