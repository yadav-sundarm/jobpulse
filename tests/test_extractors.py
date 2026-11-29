import json

import pytest

from jobpulse.extract.adzuna import AdzunaExtractor
from jobpulse.extract.errors import MissingCredentialsError
from jobpulse.extract.registry import get_extractor
from jobpulse.extract.remoteok import RemoteOKExtractor
from tests.fakes import FakeResponse, FakeSession


@pytest.fixture(autouse=True)
def _env(monkeypatch, tmp_path):
    monkeypatch.setenv("JOBPULSE_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("REMOTEOK_USER_AGENT", "test-agent")
    monkeypatch.setenv("ADZUNA_APP_ID", "id")
    monkeypatch.setenv("ADZUNA_APP_KEY", "key")
    monkeypatch.setenv("ADZUNA_COUNTRY", "in")


def no_sleep(_): pass


REMOTEOK_PAYLOAD = [
    {"legal": "attribution notice"},
    {"id": "1", "position": "Data Engineer", "company": "Acme", "tags": ["python"]},
    {"id": "2", "position": "Backend Dev", "company": "Beta", "tags": ["go"]},
]


def adzuna_page(n, count):
    return FakeResponse({"count": count, "results": [{"id": str(i), "title": f"job {i}"} for i in range(n)]})


def test_remoteok_writes_raw_and_manifest(tmp_path):
    s = FakeSession([FakeResponse(REMOTEOK_PAYLOAD)])
    result = RemoteOKExtractor(session=s, sleep=no_sleep).run("2026-11-28")
    out = tmp_path / "raw" / "remoteok" / "2026-11-28"
    assert (out / "page_001.json").exists()
    assert json.loads((out / "_manifest.json").read_text())["records"] == 2  # legal notice not counted
    assert result["records"] == 2
    assert s.calls[0]["headers"]["User-Agent"] == "test-agent"


def test_rerun_same_date_replaces_files_not_duplicates(tmp_path):
    for _ in range(2):
        RemoteOKExtractor(session=FakeSession([FakeResponse(REMOTEOK_PAYLOAD)]), sleep=no_sleep).run("2026-11-28")
    pages = list((tmp_path / "raw" / "remoteok" / "2026-11-28").glob("page_*.json"))
    assert len(pages) == 1


def test_failed_fetch_keeps_previous_raw_data(tmp_path):
    RemoteOKExtractor(session=FakeSession([FakeResponse(REMOTEOK_PAYLOAD)]), sleep=no_sleep).run("2026-11-28")
    bad = FakeSession([FakeResponse(status_code=503)] * 5)
    with pytest.raises(Exception):
        RemoteOKExtractor(session=bad, sleep=no_sleep).run("2026-11-28")
    assert (tmp_path / "raw" / "remoteok" / "2026-11-28" / "page_001.json").exists()


def test_remoteok_rejects_unexpected_payload():
    with pytest.raises(ValueError):
        RemoteOKExtractor(session=FakeSession([FakeResponse({"error": "x"})]), sleep=no_sleep).fetch("2026-11-28")


def test_adzuna_requires_credentials(monkeypatch):
    monkeypatch.setenv("ADZUNA_APP_ID", "")
    with pytest.raises(MissingCredentialsError):
        AdzunaExtractor(session=FakeSession([]), sleep=no_sleep).fetch("2026-11-28")


def test_adzuna_paginates_until_count_reached_for_each_term(monkeypatch):
    from jobpulse.utils import config
    cfg = config.load_yaml("sources.yml")["adzuna"]
    monkeypatch.setitem(cfg, "search_terms", ["data analyst", "backend developer"])
    monkeypatch.setitem(cfg, "results_per_page", 2)
    monkeypatch.setitem(cfg, "max_pages", 10)
    monkeypatch.setitem(cfg, "rate_limit_per_minute", 0)
    # term 1: 3 results total -> page1 (2), page2 (1) -> stop; term 2: 1 result -> page1 -> stop
    s = FakeSession([adzuna_page(2, 3), adzuna_page(1, 3), adzuna_page(1, 1)])
    ex = AdzunaExtractor(session=s, sleep=no_sleep)
    pages = ex.fetch("2026-11-28")
    assert [(p["search_term"], p["page"]) for p in pages] == [
        ("data analyst", 1), ("data analyst", 2), ("backend developer", 1)]
    assert ex.count_records(pages) == 4
    assert s.calls[0]["params"]["what"] == "data analyst"
    assert s.calls[1]["url"].endswith("/in/search/2")


def test_adzuna_stops_on_empty_page(monkeypatch):
    from jobpulse.utils import config
    cfg = config.load_yaml("sources.yml")["adzuna"]
    monkeypatch.setitem(cfg, "search_terms", ["x"])
    monkeypatch.setitem(cfg, "rate_limit_per_minute", 0)
    s = FakeSession([FakeResponse({"count": 0, "results": []})])
    assert AdzunaExtractor(session=s, sleep=no_sleep).fetch("2026-11-28") == []


def test_registry():
    assert get_extractor("remoteok").source == "remoteok"
    with pytest.raises(ValueError):
        get_extractor("nope")
