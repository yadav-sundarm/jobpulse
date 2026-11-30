from jobpulse.transform import clean
from jobpulse.transform.location import LocationNormalizer
from jobpulse.transform.salary import normalize_salary, parse_salary_range
from jobpulse.transform.skills import SkillDiscovery, SkillExtractor
from tests.samples import REMOTEOK_SALES

FX = {"USD": 1.0, "INR": 0.0118, "GBP": 1.27}


# ---------- clean ----------
def test_strip_html_real_posting():
    text = clean.strip_html(REMOTEOK_SALES["description"])
    assert "<" not in text and "Start a career in sales" in text
    assert "\n" in text  # paragraph break preserved


def test_strip_html_entities_and_empty():
    assert clean.strip_html("Tom &amp; Jerry<br/>2nd line") == "Tom & Jerry\n2nd line"
    assert clean.strip_html(None) == ""


def test_company_normalization():
    assert clean.normalize_company("Mayura Consultancy Services Pvt. Ltd.") == "mayura consultancy services"
    assert clean.normalize_company("Acme Inc") == clean.normalize_company("ACME Pvt. Ltd.") == "acme"
    assert clean.normalize_company("  ") is None


def test_seniority_and_employment_type():
    assert clean.infer_seniority("senior python developer") == "senior"
    assert clean.infer_seniority("data engineering intern") == "intern"
    assert clean.infer_seniority("engineering manager") == "lead"
    assert clean.infer_seniority("php / laravel developer") == "unspecified"
    assert clean.infer_employment_type("Dev", ["full time"]) == "full_time"
    assert clean.infer_employment_type("Contract Dev", []) == "contract"


def test_looks_tech():
    assert clean.looks_tech("appointment setter", ["sales", "non tech"], skills_found=True) is False  # tag wins
    assert clean.looks_tech("appointment setter", ["sales"], skills_found=False) is False
    assert clean.looks_tech("php / laravel developer", [], skills_found=False) is True
    assert clean.looks_tech("account executive", [], skills_found=True) is True


def test_content_hash_is_case_insensitive_on_city_and_stable():
    a = clean.content_hash("senior python developer", "acme", "Mumbai")
    assert a == clean.content_hash("senior python developer", "acme", "mumbai")
    assert a != clean.content_hash("senior python developer", "acme", "Pune")


# ---------- salary ----------
def test_salary_inr_to_usd_annual():
    assert normalize_salary(300000, 550000, "INR", "year", FX) == (3540.0, 6490.0)


def test_salary_zero_and_missing_mean_unknown():
    assert normalize_salary(0, 0, "USD", "year", FX) == (None, None)
    assert normalize_salary(None, None, "USD", "year", FX) == (None, None)


def test_salary_periods_swaps_and_sanity_bounds():
    assert normalize_salary(50, 50, "USD", "hour", FX) == (104000.0, 104000.0)
    assert normalize_salary(9000, 8000, "USD", "month", FX) == (96000.0, 108000.0)  # swapped, annualised
    assert normalize_salary(5, 10, "USD", "year", FX) == (None, None)               # absurdly low
    assert normalize_salary(100000, 120000, "XXX", "year", FX) == (None, None)      # unknown currency
    assert normalize_salary(100000, None, "USD", "year", FX) == (100000.0, 100000.0)


# ---------- location ----------
LOC = LocationNormalizer()


def test_location_adzuna_area_list():
    r = LOC.normalize("India, Maharashtra, Mumbai", source="adzuna")
    assert (r["city"], r["state"], r["country"], r["is_remote"]) == ("Mumbai", "Maharashtra", "India", False)


def test_location_aliases_and_default_country():
    assert LOC.normalize("Bangalore", source="adzuna")["city"] == "Bengaluru"
    r = LOC.normalize("India", source="adzuna", default_country="India")
    assert (r["city"], r["country"]) == (None, "India")


def test_location_remote_detection():
    assert LOC.normalize("", source="remoteok")["is_remote"] is True
    r = LOC.normalize("London | Remote OK", source="hn_hiring")
    assert (r["city"], r["country"], r["is_remote"]) == ("London", "United Kingdom", True)
    assert LOC.normalize("Onsite in Pune", source="hn_hiring")["is_remote"] is False


def test_location_short_aliases_need_capitals():
    assert LOC.normalize("Remote (US only)", source="hn_hiring")["country"] == "United States"
    assert LOC.normalize("join us, we are remote", source="hn_hiring")["country"] is None


# ---------- skills ----------
EX = SkillExtractor()


def names(text, tags=None):
    return {h.skill for h in EX.extract(text, tags)}


def test_skills_real_laravel_posting():
    assert {"php", "laravel"} <= names("PHP / Laravel Developer\nweb applications using Laravel framework")


def test_skills_special_characters():
    assert names("C++ and C# developer") >= {"c++", "c#"}
    assert names("Experience with Node.js and CI/CD") >= {"node.js", "ci/cd"}
    assert names("ASP.NET Core role") == {"asp.net"}          # not also '.net'
    assert names("using .NET") == {".net"}


def test_skills_no_substring_false_positives():
    assert names("We use MySQL and NoSQL") == {"mysql", "nosql"}   # not 'sql'
    assert names("JavaScript only") == {"javascript"}              # not 'java'
    assert names("postgres") == {"postgresql"}


def test_skills_ambiguous_words_need_context_and_case():
    assert "go" not in names("Go to market strategy for the sales team")
    assert "go" in names("Backend developer: we use Go and Python")
    assert "excel" not in names("Excel at teamwork. Software engineer role")
    assert "excel" in names("Data analyst with Excel, SQL")
    assert "r" not in names("R&D software engineer")
    assert "r" in names("Statistics: R and Python for data analysis")


def test_skills_from_tags():
    assert names("A job", tags=["python", "django"]) == {"python", "django"}


def test_discovery_fuzzy_and_candidates():
    disc = SkillDiscovery(EX)
    hits, cands = disc.discover("Experience with Python, Postgre SQL, and Snowplow.", already={"python"})
    assert [(h.skill, h.method) for h in hits] == [("postgresql", "fuzzy")]
    assert [c[0] for c in cands] == ["snowplow"]
    assert disc.discover("We value teamwork and communication.", set()) == ([], [])


def test_discovery_strips_trailing_filler_words():
    _, cands = SkillDiscovery(EX).discover("Experience with Snowplow required.", set())
    assert [c[0] for c in cands] == ["snowplow"]


def test_discovery_ignores_phrases_employer_and_generic_suffix():
    text = ("Experience with forward deployed engineering, EHR integrations and Capgemini. "
            "Experience with Python programming.")
    hits, cands = SkillDiscovery(EX).discover(text, set(), exclude={"capgemini"})
    assert hits == [] and cands == []          # phrases are not skills; employer excluded; 'Python programming' = python


def test_discovery_hint_only_when_a_real_near_match():
    _, cands = SkillDiscovery(EX).discover("Experience with Zipkin.", set())
    assert cands == [("zipkin", None, 0.0)]      # no misleading hint like 'zipkin ~ linux'


def test_new_dictionary_entries_from_real_data():
    assert names("Hands-on with LlamaIndex, LiteLLM and Datadog") == {"llamaindex", "litellm", "datadog"}
    assert names("Java, Hibernate, LightGBM") == {"java", "hibernate", "lightgbm"}
    assert "rag" not in names("Rag and cloth recycling, software company")
    assert "rag" in names("Backend engineers building RAG pipelines")


def test_known_but_restricted_spellings_are_not_new_candidates():
    _, cands = SkillDiscovery(EX).discover("Experience with Excel, Swift and Zipkin.", set())
    assert [c[0] for c in cands] == ["zipkin"]      # 'Excel'/'Swift' are known skills, just context-restricted


def test_promoted_skills_from_the_review_queue():
    assert names("Data engineer: ClickHouse, Parquet, Iceberg and Delta") == {"clickhouse", "parquet", "iceberg", "delta lake"}
    assert names("Healthcare engineer: HL7 and FHIR") == {"hl7", "fhir"}
    assert "node.js" in names("Backend developer: Node and React")
    assert "node.js" not in names("Kubernetes node pools, software team")   # lowercase 'node' stays out


# ---------- salary ranges in free text ----------
def test_salary_text_real_hn_header_without_currency_assumes_usd():
    assert parse_salary_range("Reducto | Multiple Engineering Roles | San Francisco | ONSITE | Full-time | 200k - 325k + Equity") \
        == (200000.0, 325000.0, "USD", "year")


def test_salary_text_formats():
    assert parse_salary_range("Remote | $120-160k") == (120000.0, 160000.0, "USD", "year")           # k applies to both
    assert parse_salary_range("London | \u00a350,000 - \u00a360,000") == (50000.0, 60000.0, "GBP", "year")
    assert parse_salary_range("Contract $50-70/hr") == (50.0, 70.0, "USD", "hour")
    assert parse_salary_range("EUR 80k to 100k") == (80000.0, 100000.0, "EUR", "year")


def test_salary_text_ignores_things_that_are_not_pay():
    for text in ["up to \u00a390k + up to 1% equity",       # a ceiling, not a range
                 "5-10 years of experience", "2020-2025", "Series A: $20-30M raised",
                 "10-20k users", "$15-20k MRR", "team of 50-100 people"]:
        assert parse_salary_range(text) is None, text
