from __future__ import annotations
from datetime import date, datetime


def to_date(value: str | date | datetime) -> date:
    """Accepts 'YYYY-MM-DD', date or datetime (Airflow's {{ ds }} is a string)."""
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return datetime.strptime(value, "%Y-%m-%d").date()


def date_key(value: str | date | datetime) -> int:
    """date -> YYYYMMDD integer, matching dw.dim_date.date_key."""
    return int(to_date(value).strftime("%Y%m%d"))
