"""Fixtures. The first RemoteOK and Adzuna records are real postings captured from the live APIs."""
import copy

REMOTEOK_LEGAL = {"legal": "https://remoteok.com attribution notice"}

REMOTEOK_SALES = {
    "slug": "remote-appointment-setter-convertros-1138257", "id": "1138257", "epoch": 1795852806,
    "date": "2026-11-28T08:00:06+00:00", "company": "Convertros", "position": "Appointment Setter",
    "tags": ["education", "marketing", "sales", "full time", "non tech"],
    "description": "<p><strong>Start a career in sales with real earning potential!</strong></p>"
                   "<p>The <strong>Remote Appointment Setter</strong> plays a key role in driving growth</p>",
    "location": "", "salary_min": 0, "salary_max": 0,
    "url": "https://remoteOK.com/remote-jobs/remote-appointment-setter-convertros-1138257",
}

REMOTEOK_PYTHON = {
    "id": "2000001", "date": "2026-11-28T09:00:00+00:00", "company": "Acme Inc",
    "position": "Senior Python Developer", "tags": ["python", "django", "full time"],
    "description": "<p>We use Python, Django and PostgreSQL on AWS. Experience with Snowplow preferred.</p>", "location": "",
    "salary_min": 100000, "salary_max": 120000, "url": "https://remoteok.com/remote-jobs/2000001",
}

ADZUNA_LARAVEL = {
    "location": {"area": ["India"], "display_name": "India"}, "id": "5982634658",
    "company": {"display_name": "Mayura Consultancy Services"}, "salary_is_predicted": "0",
    "description": "Responsibilities - Application Development: Develop, maintain, and enhance web applications "
                   "using Laravel framework. Write clean, efficient, and reusable code",
    "salary_max": 550000, "salary_min": 300000, "contract_time": "full_time",
    "created": "2026-11-29T18:43:58Z", "title": "PHP / Laravel Developer",
    "redirect_url": "https://www.adzuna.in/details/5982634658",
    "category": {"label": "IT Jobs", "tag": "it-jobs"},
}

ADZUNA_PYTHON_DUP = {
    "location": {"area": ["India"], "display_name": "India"}, "id": "7000001",
    "company": {"display_name": "Acme Pvt. Ltd."}, "salary_is_predicted": "1",
    "description": "Senior Python developer needed.", "created": "2026-11-29T10:00:00Z",
    "title": "Senior Python Developer", "redirect_url": "https://www.adzuna.in/details/7000001",
    "category": {"label": "IT Jobs"},
}

ADZUNA_MUMBAI = {
    "location": {"area": ["India", "Maharashtra", "Mumbai"], "display_name": "Mumbai, Maharashtra"},
    "id": "7000002", "company": {"display_name": "Zeta Labs"}, "salary_is_predicted": "1",
    "salary_min": 1200000, "salary_max": 1800000,
    "description": "Data analyst. Experience with SQL, Tableau, Postgre SQL and Snowplow required.",
    "created": "2026-11-29T11:00:00Z", "title": "Data Analyst", "redirect_url": "https://www.adzuna.in/details/7000002",
    "category": {"label": "IT Jobs"},
}


def remoteok_page(*items):
    return {"fetched_for": "2026-11-29", "items": [copy.deepcopy(REMOTEOK_LEGAL), *copy.deepcopy(items)]}


def adzuna_page(*items, country="in"):
    return {"search_term": "data analyst", "country": country, "page": 1,
            "response": {"count": len(items), "results": copy.deepcopy(list(items))}}


HN_THREAD_NEW = {"objectID": "9002", "title": "Ask HN: Who is hiring? (November 2026)", "created_at": "2026-11-02T15:00:07Z"}
HN_THREAD_OLD = {"objectID": "9001", "title": "Ask HN: Who is hiring? (October 2026)", "created_at": "2026-10-01T15:00:07Z"}
HN_WANTED = {"objectID": "9003", "title": "Ask HN: Who wants to be hired? (November 2026)", "created_at": "2026-11-02T15:00:09Z"}

HN_COMMENTS = [
    {"id": 1, "author": "a", "created_at": "2026-11-02T16:00:00Z",
     "text": "Globex | Backend Engineer | Berlin, Germany | Remote OK<p>We use Go, Kafka and PostgreSQL. "
             "Experience with Kubernetes required.", "children": [{"id": 99, "text": "reply"}]},
    {"id": 2, "author": "b", "created_at": "2026-11-02T16:05:00Z", "text": "Just a discussion comment without a header"},
    {"id": 3, "author": "c", "created_at": "2026-11-02T16:10:00Z", "text": None},
]
