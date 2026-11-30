import pytest

from jobpulse.extract.hn_hiring import HNHiringExtractor
from jobpulse.transform.build import Builder
from jobpulse.transform.parse import parse_adzuna, parse_hn, parse_hn_header, parse_remoteok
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
    assert sorted(x["reason"] for x in rejects) == ["empty comment", "no recognisable header"]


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


# ---------- HN header parsing: real headers from the first live run ----------
def test_hn_header_standard_order_drops_urls_from_location():
    c, t, loc, why = parse_hn_header(
        "myDataValue | Founding Product Engineer | London (Canary Wharf) | HYBRID, 2 days/week in office | "
        "up to \u00a390k + up to 1% equity | https://www.mydatavalue.com/founding-product-engineer/")
    assert (c, t, why) == ("myDataValue", "Founding Product Engineer", None)
    assert "London" in loc and "http" not in loc


def test_hn_header_role_not_in_second_field():
    c, t, loc, _ = parse_hn_header("Better Stack | https://betterstack.com/ | /^Full-?stack Engineer$/i | Remote (North America & Europe)")
    assert c == "Better Stack" and "Engineer" in t and "http" not in t
    c, t, loc, _ = parse_hn_header(
        "ALBERT | REMOTE, ALMOST ANYWHERE | New grads who've shipped AI features + Principal/Distinguished engineers "
        "for net-new consumer products | senior track up to ~$750k")
    assert c == "ALBERT" and t.startswith("New grads") and "REMOTE" in loc


def test_hn_header_without_any_role_is_unspecified_not_wrong():
    c, t, loc, why = parse_hn_header("VictoriaMetrics | Remote | EMEA, North America | Hiring")
    assert (c, t, why) == ("VictoriaMetrics", "Unspecified role", None) and "Remote" in loc


def test_hn_header_rescues_free_form_hiring_posts():
    assert parse_hn_header("Duranta (https://getduranta.com/) is hiring a computer vision engineer, enterprise account")[:2] \
        == ("Duranta", "computer vision engineer")
    assert parse_hn_header("DuckDuckGo - we are looking for candidates that are excited to join us")[:2] == ("DuckDuckGo", "Multiple roles")
    c, t, *_ = parse_hn_header("We are hiring for several roles at StudyTurtle, an edutainment brand")
    assert (c, t) == ("StudyTurtle", "several roles")   # not company "We"


def test_hn_header_labels_non_postings_distinctly():
    why = lambda h: parse_hn_header(h)[3]  # noqa: E731
    assert why("UPDATE (Nov 13): We're no longer taking applications for these roles.") == "update or closed notice"
    assert why("update (Nov 20, 2026) - this position has been filled.") == "update or closed notice"
    assert why("Apply here: https://tally.so/r/BzrbN7?source=hn") == "fragment (not a posting)"
    assert why("Location: Huntington Beach, CA, USA") == "fragment (not a posting)"
    assert why("*Software Engineer \u2014 Remote \u2014 US Only* - US Work Authorization Required") == "no recognisable header"


def test_non_tech_signal_categories_do_not_make_a_sales_ad_tech():
    sales = {**ADZUNA_PYTHON_DUP, "id": "8", "title": "Account Executive",
             "description": "Advanced Excel and GDPR knowledge required. Statistics a plus."}
    rows, _ = parse_adzuna([adzuna_page(sales)], RUN)
    recs, _ = Builder().build(rows)
    assert {s for s, *_ in recs[0]["skills"]} >= {"gdpr", "excel", "statistics"} and recs[0]["is_tech"] is False


def test_business_tools_are_skills_but_not_a_tech_signal():
    ad = {**ADZUNA_PYTHON_DUP, "id": "9", "title": "Sales Operations Specialist",
          "description": "Own Salesforce, CRM and ERP reporting for the sales team."}
    rows, _ = parse_adzuna([adzuna_page(ad)], RUN)
    recs, _ = Builder().build(rows)
    assert {s for s, *_ in recs[0]["skills"]} >= {"salesforce", "crm", "erp"} and recs[0]["is_tech"] is False


def test_hn_posting_salary_is_parsed_from_the_header():
    comments = [{"id": 11, "created_at": "2026-11-02T16:00:00Z",
                 "text": "Reducto | Multiple Engineering Roles | San Francisco | ONSITE | Full-time | 200k - 325k + Equity"},
                {"id": 12, "created_at": "2026-11-02T16:01:00Z",
                 "text": "myDataValue | Founding Product Engineer | London | up to \u00a390k + up to 1% equity"}]
    rows, _ = parse_hn([{"comments": comments}], RUN)
    by_id = {r["source_posting_id"]: r for r in rows}
    assert (by_id["11"]["salary_min"], by_id["11"]["salary_max"], by_id["11"]["salary_currency"]) == (200000.0, 325000.0, "USD")
    assert by_id["12"]["salary_min"] is None                      # 'up to' is not a range: left unknown
    recs, _ = Builder().build(rows)
    assert next(r for r in recs if r["source_posting_id"] == "11")["salary_min_usd"] == 200000.0
