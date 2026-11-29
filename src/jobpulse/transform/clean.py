"""Text cleaning and small derived fields (company/title normalization, seniority, hash)."""
from __future__ import annotations
import hashlib
import html
import re

_BREAKS = re.compile(r"</?(?:p|div|li|ul|ol|h[1-6]|tr|table)\b[^>]*>|<br\s*/?>", re.I)
_TAGS = re.compile(r"<[^>]+>")
_COMPANY_SUFFIXES = {"inc", "llc", "ltd", "limited", "pvt", "private", "corp", "corporation", "co",
                     "gmbh", "plc", "pte", "llp", "ag", "sa", "bv", "incorporated"}
_TECH_TITLE = re.compile(
    r"\b(developer|engineer|engineering|programmer|software|devops|sre|data|analyst|analytics|scientist|"
    r"architect|full[- ]?stack|front[- ]?end|back[- ]?end|machine learning|ml|ai|qa|tester|sdet|dba|"
    r"cloud|security|platform|infrastructure|mobile|ios|android|web)\b", re.I)


def strip_html(text: str | None) -> str:
    """HTML -> readable plain text (block tags become line breaks, entities decoded)."""
    if not text:
        return ""
    t = _BREAKS.sub("\n", text)
    t = _TAGS.sub("", t)
    t = html.unescape(t)
    t = re.sub(r"[ \t\r\f\v\u00a0]+", " ", t)
    t = re.sub(r" ?\n ?", "\n", t)
    t = re.sub(r"\n{3,}", "\n\n", t)
    return t.strip()


def normalize_company(name: str | None) -> str | None:
    """Lowercase, drop punctuation and legal suffixes: 'Acme Pvt. Ltd.' -> 'acme'."""
    if not name:
        return None
    tokens = re.sub(r"[^\w\s&]", " ", name.lower()).split()
    while tokens and tokens[-1] in _COMPANY_SUFFIXES:
        tokens.pop()
    return " ".join(tokens) or None


def normalize_title(title: str | None) -> str | None:
    if not title:
        return None
    t = re.sub(r"\(.*?\)|\[.*?\]", " ", title.lower())
    t = re.sub(r"\s+", " ", t).strip(" -|,:")
    return t or None


def infer_seniority(title_norm: str | None) -> str:
    t = title_norm or ""
    if re.search(r"\b(intern|internship|trainee|apprentice)\b", t):
        return "intern"
    if re.search(r"\b(lead|principal|staff|architect|head of|director|vp|manager)\b", t):
        return "lead"
    if re.search(r"\b(senior|sr\.?|iii|iv)\b", t):
        return "senior"
    if re.search(r"\b(junior|jr\.?|entry[- ]level|graduate|fresher|associate)\b", t):
        return "junior"
    return "unspecified"


def infer_employment_type(title: str | None, tags: list[str] | None) -> str | None:
    blob = " ".join([title or "", *(tags or [])]).lower()
    if re.search(r"\bintern(ship)?\b", blob):
        return "internship"
    if re.search(r"\b(contract|freelance)\b", blob):
        return "contract"
    if re.search(r"\bpart[- ]time\b", blob):
        return "part_time"
    if re.search(r"\bfull[- ]time\b", blob):
        return "full_time"
    return None


def looks_tech(title_norm: str | None, tags: list[str] | None, skills_found: bool) -> bool:
    """False for explicitly non-tech ads (RemoteOK tags them) and for ads with no tech signal."""
    tag_blob = " ".join(tags or []).lower()
    if "non tech" in tag_blob or "non-tech" in tag_blob:
        return False
    if skills_found:
        return True
    return bool(title_norm and _TECH_TITLE.search(title_norm))


def content_hash(title_norm: str | None, company_norm: str | None, city: str | None) -> str:
    """Fingerprint for cross-source duplicate detection."""
    key = "|".join(x or "" for x in (title_norm, company_norm, (city or "").lower()))
    return hashlib.sha256(key.encode("utf-8")).hexdigest()
