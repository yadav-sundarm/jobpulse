"""Tiny fakes so extractor tests never touch the network."""
import requests


class FakeResponse:
    def __init__(self, json_data=None, status_code=200, headers=None):
        self._json, self.status_code, self.headers = json_data, status_code, headers or {}

    def json(self):
        return self._json

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}")


class FakeSession:
    """Returns queued responses (or raises queued exceptions) in order; records every call."""

    def __init__(self, queue):
        self.queue, self.calls = list(queue), []

    def get(self, url, params=None, headers=None, timeout=None):
        self.calls.append({"url": url, "params": params, "headers": headers})
        item = self.queue.pop(0)
        if isinstance(item, Exception):
            raise item
        return item
