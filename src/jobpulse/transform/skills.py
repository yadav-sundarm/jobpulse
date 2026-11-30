"""Skill extraction in two tiers.

Tier 1 (dictionary): word-boundary regexes built from config/skills.yml. Deterministic, explainable.
  Regex (not spaCy's tokenizer) because tokenizers split 'C++', 'C#', '.NET', 'Node.js', 'CI/CD'.
  Ambiguous spellings ('Go', 'R', 'Excel', 'Swift', 'Spark') match only in exact case AND only when the
  text has programming context, so 'Go to market' or 'excel at teamwork' do not create skills.

Tier 2 (discovery): finds skills the dictionary does not list, in requirement-style phrases
  ('experience with X, Y and Z'). Near-misses of known skills ('postgre sql') are mapped to the
  canonical skill by fuzzy string similarity; everything else goes to a review queue
  (dw.skill_candidates) instead of polluting dim_skill.
"""
from __future__ import annotations
import difflib
import re
from dataclasses import dataclass

from jobpulse.utils.config import load_yaml

_L = r"(?<![A-Za-z0-9_+#.])"
_R = r"(?![A-Za-z0-9_+#])"
_AMBIGUOUS_R = _R + r"(?![&-])(?!\s+(?:to|ahead|forward|live|in|at)\b)"


def _phrase(alias: str) -> str:
    return r"\s+".join(re.escape(tok) for tok in alias.split())


@dataclass(frozen=True)
class SkillHit:
    skill: str
    method: str          # 'dictionary' | 'fuzzy'
    confidence: float


class SkillExtractor:
    def __init__(self, cfg: dict | None = None):
        cfg = cfg or load_yaml("skills.yml")
        self.skills = cfg["skills"]
        self.context_words = set(cfg.get("context_words", []))
        self._normal: list[tuple[str, re.Pattern]] = []
        self._ambiguous: list[tuple[str, re.Pattern]] = []
        self.surface_to_skill: dict[str, str] = {}
        self.known_lower: set[str] = set()  # every spelling we know, incl. case/context-restricted ones
        for sk in self.skills:
            names = ([sk["name"]] if sk.get("match_name", True) else []) + list(sk.get("aliases", []))
            for n in names:
                self.surface_to_skill[n.lower()] = sk["name"]
            if names:
                alt = "|".join(_phrase(n) for n in sorted(names, key=len, reverse=True))
                self._normal.append((sk["name"], re.compile(_L + "(?:" + alt + ")" + _R, re.I)))
            amb = sk.get("ambiguous_aliases", [])
            self.known_lower.update(a.lower() for a in amb)
            if amb:
                alt = "|".join(_phrase(n) for n in sorted(amb, key=len, reverse=True))
                self._ambiguous.append((sk["name"], re.compile(_L + "(?:" + alt + ")" + _AMBIGUOUS_R)))

    def has_context(self, text: str) -> bool:
        return bool(self.context_words & set(re.findall(r"[a-z]+", text.lower())))

    def extract(self, text: str, tags: list[str] | None = None) -> list[SkillHit]:
        blob = "\n".join([text or "", *(tags or [])])
        found: dict[str, SkillHit] = {}
        for name, pat in self._normal:
            if pat.search(blob):
                found[name] = SkillHit(name, "dictionary", 1.0)
        if self._ambiguous and self.has_context(blob):
            for name, pat in self._ambiguous:
                if name not in found and pat.search(blob):
                    found[name] = SkillHit(name, "dictionary", 1.0)
        return [found[k] for k in sorted(found)]


_TRIGGER = re.compile(
    r"(?:experience\s+(?:with|in|using)|proficien(?:t|cy)\s+(?:in|with)|knowledge\s+of|"
    r"familiar(?:ity)?\s+with|skilled\s+in|expertise\s+in|hands[- ]on\s+(?:with|in|experience\s+with)|"
    r"working\s+knowledge\s+of|strong\s+(?:in|with))\s+([^.;:\n]{3,160})", re.I)
_SPLIT = re.compile(r",|/|&|\band\b|\bor\b|\(|\)|\bincluding\b|\bsuch as\b|\be\.g\.", re.I)
_TRAILING = re.compile(
    r"\s+(?:programming|language|languages|framework|frameworks|library|libraries|tools?|stack|development|"
    r"platforms?|technologies|skills?|experience|knowledge|required|preferred|desired|needed|mandatory|"
    r"essential|plus|is|are|a|an|the|will|would|be|etc)$", re.I)
_STOP = {"experience", "knowledge", "skills", "team", "teams", "communication", "strong", "good", "ability",
         "working", "work", "years", "year", "plus", "etc", "other", "related", "similar", "tools", "technologies",
         "development", "software", "systems", "systems", "environment", "projects", "building", "using",
         "the", "a", "an", "of", "in", "with", "problem solving", "teamwork", "english", "technical",
         "agile", "scrum", "kanban", "leadership", "collaboration", "mentoring", "architecture", "design",
         "testing", "debugging", "documentation", "management", "planning", "analysis", "research"}


class SkillDiscovery:
    """Tier 2. Returns (fuzzy_hits, candidates) for text the dictionary did not fully explain.

    Precision first, because candidates go to a human review queue:
    - fuzzy hits: near-misses of a known skill ('Postgre SQL' -> postgresql);
    - candidates: SINGLE-token names only (tools/libraries/frameworks are almost always one token;
      phrases like 'forward deployed engineering' are not skills), capitalised or containing symbols,
      and never the employer's own name. A nearest-skill hint is kept only when it is a real near-match.
    """

    HINT_MIN_SIMILARITY = 0.75

    def __init__(self, extractor: SkillExtractor, threshold: float = 0.86):
        self.ex = extractor
        self.threshold = threshold
        self._surfaces = list(extractor.surface_to_skill)
        self._known = extractor.known_lower | set(extractor.surface_to_skill)

    def discover(self, text: str, already: set[str], exclude: frozenset[str] | set[str] = frozenset()
                 ) -> tuple[list[SkillHit], list[tuple[str, str | None, float]]]:
        hits: dict[str, SkillHit] = {}
        candidates: dict[str, tuple[str, str | None, float]] = {}
        for m in _TRIGGER.finditer(text or ""):
            for raw in _SPLIT.split(m.group(1)):
                item = re.sub(r"^(?:the|a|an|of|and|strong|good|solid|working|with)\s+", "", raw.strip(), flags=re.I)
                item = item.strip(" -*•:\"'")
                while _TRAILING.search(item):
                    item = _TRAILING.sub("", item).strip()
                low = item.lower()
                if not item or len(item) > 30 or len(item.split()) > 3 or low in _STOP:
                    continue
                if not re.fullmatch(r"[A-Za-z0-9.+#/\- ]+", item):
                    continue
                if low in self._known:
                    continue  # known spelling (even a case/context-restricted one): not a new skill
                close = difflib.get_close_matches(low, self._surfaces, n=1, cutoff=self.threshold)
                if close:
                    skill = self.ex.surface_to_skill[close[0]]
                    ratio = difflib.SequenceMatcher(None, low, close[0]).ratio()
                    if skill not in already and skill not in hits:
                        hits[skill] = SkillHit(skill, "fuzzy", round(ratio, 3))
                elif (re.fullmatch(r"[A-Za-z][A-Za-z0-9.+#\-]{2,24}", item) and low not in exclude
                      and re.search(r"[A-Z0-9.+#\-]", item)):
                    best = difflib.get_close_matches(low, self._surfaces, n=1, cutoff=0.5)
                    sim = difflib.SequenceMatcher(None, low, best[0]).ratio() if best else 0.0
                    nearest = self.ex.surface_to_skill[best[0]] if best and sim >= self.HINT_MIN_SIMILARITY else None
                    candidates[low] = (low, nearest, round(sim, 3) if nearest else 0.0)
        return list(hits.values()), list(candidates.values())
