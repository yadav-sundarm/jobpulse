from pathlib import Path
from jobpulse.utils.dates import date_key, to_date
from jobpulse.utils.config import load_yaml

ROOT = Path(__file__).resolve().parents[1]


def test_date_key():
    assert date_key("2026-11-27") == 20261127
    assert to_date("2026-11-27").isoformat() == "2026-11-27"


def test_configs_load():
    skills = load_yaml("skills.yml")["skills"]
    names = [s["name"] for s in skills]
    assert len(names) == len(set(names)), "duplicate canonical skills"
    assert "python" in names
    assert load_yaml("locations.yml")["fx_rates_to_usd"]["USD"] == 1.0
    assert {"adzuna", "remoteok", "hn_hiring"} <= set(load_yaml("sources.yml"))


def test_sql_files_present_and_ordered():
    files = sorted(p.name for p in (ROOT / "sql").glob("*.sql"))
    assert files == sorted(files) and len(files) == 5
