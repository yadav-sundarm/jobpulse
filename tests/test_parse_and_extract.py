import pytest

from jobpulse.extract.hn_hiring import HNHiringExtractor
from jobpulse.transform.build import Builder
from jobpulse.transform.parse import parse_adzuna, parse_hn, parse_remoteok
from tests.fakes import FakeResponse, FakeSession
from tests.samples import *  # noqa: F401,F403

RUN = "2026-11-29"


def test_parse_remoteok_skips_legal_zero_salary_and_rejects_bad_rows():
    page = remoteok_page(REMOTEOK_SALES, {"id": "5"})  # second row has no position
    rows, rejects = parse_remoteok([page], RUN)
    assert [r["source_posting_id"] for r in rows] == ["1138257"]
    assert rows[0]["salary_min"] is None and rows[0]["salary_max"] is None  # 0 means 'not given'
    assert rows[0]["location_raw"] is None and rows[0]["salary_currency"] == "USD"
    assert len(rejects) == 1 and "missing" in rejects[0]["reason"]


def test_parse_adzuna_unpacks_nested_fields_and_dedupes_across_pages():
    rows, rejects = parse_adzuna([adzuna_page(ADZUNA_LARAVEL), adzuna_page(ADZUNA_LARAVEL, ADZUNA_MUMBAI)], RUN)
    assert sorted(r["source_posting_id"] for r in rows) == ["5982634658", "7000002"]  # same job on 2 pages -> 1 row
    laravel = next(r for r in rows if r["source_posting_id"] == "5982634658")
    assert laravel["company"] == "Mayura Consultancy Services"
    assert laravel["location_raw"] == "India" and laravel["salary_currency"] == "INR"
    assert laravel["salary_is_estimated"] is False
    mumbai = next(r for r in rows if r["source_posting_id"] == "7000002")
    assert mumbai["location_raw"] == "India, Maharashtra, Mumbai" and mumbai["salary_is_estimated"] is True


def test_parse_hn_header_convention_and_rejects():
    rows, rejects = parse_hn([{"comments": HN_COMMENTS}], RUN)
    assert len(rows) == 1
    r = rows[0]
    assert (r["company"], r["title"]) == ("Globex", "Backend Engineer")
    assert "Berlin" in r["location_raw"] and "Kafka" in r["description"]
    assert sorted(x["reason"] for x in rejects) == ["empty comment", "no 'Company | Role' header"]


def test_builder_on_the_two_real_postings(monkeypatch):
    monkeypatch.setenv("ADZUNA_COUNTRY", "in")
    rem, _ = parse_remoteok([remoteok_page(REMOTEOK_SALES)], RUN)
    adz, _ = parse_adzuna([adzuna_page(ADZUNA_LARAVEL)], RUN)
    recs, _ = Builder().build(rem + adz)
    sales = next(r for r in recs if r["source"] == "remoteok")
    assert sales["is_tech"] is False and sales["is_remote"] is True and sales["salary_min_usd"] is None
    assert sales["company_norm"] == "convertros" and "<" not in sales["description"]
    laravel = next(r for r in recs if r["source"] == "adzuna")
    assert laravel["is_tech"] is True and laravel["country"] == "India" and laravel["city"] is None
    assert (laravel["salary_min_usd"], laravel["salary_max_usd"]) == (3540.0, 6490.0)
    assert {s for s, *_ in laravel["skills"]} >= {"php", "laravel"}
    assert str(laravel["posted_date"]) == "2026-11-29"


def test_builder_keeps_richest_copy_of_a_repeated_posting():
    short = {**parse_adzuna([adzuna_page(ADZUNA_PYTHON_DUP)], RUN)[0][0]}
    longer = {**short, "description": short["description"] + " Lots more detail about the role here."}
    recs, _ = Builder().build([short, longer])
    assert len(recs) == 1 and "Lots more detail" in recs[0]["description"]


# ---------- HN extractor ----------
def test_hn_extractor_picks_newest_thread_not_after_date_and_drops_replies(tmp_path, monkeypatch):
    monkeypatch.setenv("JOBPULSE_DATA_DIR", str(tmp_path))
    hits = {"hits": [HN_WANTED, HN_THREAD_NEW, HN_THREAD_OLD]}
    tree = {"id": 9002, "children": HN_COMMENTS}
    s = FakeSession([FakeResponse(hits), FakeResponse(tree)])
    ex = HNHiringExtractor(session=s, sleep=lambda _: None)
    result = ex.run("2026-11-29")
    assert s.calls[1]["url"].endswith("/items/9002")           # November thread, not 'wants to be hired'
    assert result["records"] == 2                              # comment with text=None dropped
    import json
    page = json.loads((ex.raw_path("2026-11-29") / "page_001.json").read_text())
    assert "children" not in page["comments"][0]               # nested replies are not stored


def test_hn_extractor_uses_older_thread_for_older_date(tmp_path, monkeypatch):
    monkeypatch.setenv("JOBPULSE_DATA_DIR", str(tmp_path))
    s = FakeSession([FakeResponse({"hits": [HN_THREAD_NEW, HN_THREAD_OLD]}), FakeResponse({"children": []})])
    HNHiringExtractor(session=s, sleep=lambda _: None).fetch("2026-10-15")
    assert s.calls[1]["url"].endswith("/items/9001")


def test_hn_extractor_errors_when_no_thread_exists():
    s = FakeSession([FakeResponse({"hits": [HN_THREAD_NEW]})])
    with pytest.raises(ValueError):
        HNHiringExtractor(session=s, sleep=lambda _: None).fetch("2026-01-01")
