"""Free-text location -> (city, state, country, is_remote)."""
from __future__ import annotations
import re

from jobpulse.utils.config import load_yaml


class LocationNormalizer:
    def __init__(self, cfg: dict | None = None):
        cfg = cfg or load_yaml("locations.yml")
        self.city_country: dict[str, str] = {}
        for country, cities in cfg["cities_by_country"].items():
            for city in cities:
                self.city_country[city.lower()] = country
        self.canonical_city = {c.lower(): c for cs in cfg["cities_by_country"].values() for c in cs}
        for alias, city in cfg.get("city_aliases", {}).items():
            self.canonical_city[alias.lower()] = city
            self.city_country.setdefault(alias.lower(), self.city_country.get(city.lower()))
        self.states = {s.lower(): s for s in cfg.get("states", [])}
        self.countries = {k.lower(): v for k, v in cfg.get("countries", {}).items()}
        self.remote_re = re.compile(
            r"(?<![\w-])(?:" + "|".join(re.escape(k) for k in cfg["remote_keywords"]) + r")(?![\w-])", re.I)
        self.city_re = self._alt(self.canonical_city)
        self.state_re = self._alt(self.states)
        self.country_re = self._alt(self.countries)

    @staticmethod
    def _alt(mapping: dict) -> re.Pattern:
        keys = sorted(mapping, key=len, reverse=True)
        return re.compile(r"(?<![\w])(?:" + "|".join(re.escape(k) for k in keys) + r")(?![\w])", re.I)

    @staticmethod
    def _find(pattern: re.Pattern, text: str):
        """First match; short aliases (US, UK, SF, NYC) only count when written in capitals,
        so 'join us' or 'we are in sf-style offices' do not become places."""
        for m in pattern.finditer(text):
            if len(m.group(0)) > 3 or m.group(0).isupper():
                return m
        return None

    def normalize(self, location_raw: str | None, *, source: str = "", default_country: str | None = None,
                  hint: str = "") -> dict:
        raw = (location_raw or "").strip()
        is_remote = source == "remoteok" or bool(self.remote_re.search(f"{raw} {hint}"))
        city = state = country = None

        m = self._find(self.city_re, raw)  # earliest mention wins ("Mumbai / Pune" -> Mumbai)
        if m:
            city = self.canonical_city[m.group(0).lower()]
            country = self.city_country.get(city.lower()) or self.city_country.get(m.group(0).lower())
        m = self._find(self.state_re, raw)
        if m and (city is None or m.group(0).lower() != city.lower()):
            state = self.states[m.group(0).lower()]
        m = self._find(self.country_re, raw)
        if m:
            country = self.countries[m.group(0).lower()]
        if country is None and default_country and raw:
            country = default_country
        return {"city": city, "state": state, "country": country, "is_remote": is_remote}
