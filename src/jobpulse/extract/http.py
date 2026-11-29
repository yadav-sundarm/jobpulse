"""Shared HTTP helpers: rate limiting and retrying JSON GETs."""
from __future__ import annotations
import time
from typing import Any, Callable

import requests

from jobpulse.extract.errors import RetryableHTTPError
from jobpulse.utils.logging import get_logger

log = get_logger(__name__)

RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class RateLimiter:
    """Blocks so calls are at least 60/per_minute seconds apart. per_minute=0 disables it."""

    def __init__(self, per_minute: float = 0, clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep):
        self.min_interval = 60.0 / per_minute if per_minute else 0.0
        self._clock, self._sleep = clock, sleep
        self._last: float | None = None

    def wait(self) -> None:
        if self.min_interval and self._last is not None:
            remaining = self._last + self.min_interval - self._clock()
            if remaining > 0:
                self._sleep(remaining)
        self._last = self._clock()


def get_json(session, url: str, *, params: dict | None = None, headers: dict | None = None,
             limiter: RateLimiter | None = None, timeout: float = 30,
             max_attempts: int = 5, backoff: float = 2.0,
             sleep: Callable[[float], None] = time.sleep) -> Any:
    """GET url and return parsed JSON, retrying transient failures with exponential backoff.

    Retries: connection errors, timeouts, HTTP 429/5xx (honours Retry-After).
    Does NOT retry other 4xx (bad key, bad request): those raise immediately.
    """
    for attempt in range(1, max_attempts + 1):
        if limiter:
            limiter.wait()
        retry_after = None
        try:
            resp = session.get(url, params=params, headers=headers, timeout=timeout)
            if resp.status_code in RETRYABLE_STATUS:
                retry_after = resp.headers.get("Retry-After")
                raise RetryableHTTPError(f"HTTP {resp.status_code} from {url}")
            resp.raise_for_status()
            return resp.json()
        except (requests.ConnectionError, requests.Timeout, RetryableHTTPError) as exc:
            if attempt == max_attempts:
                log.error("giving up", extra={"url": url, "attempts": attempt, "error": str(exc)})
                raise
            delay = backoff ** attempt
            if retry_after and str(retry_after).isdigit():
                delay = max(delay, float(retry_after))
            log.warning("retrying", extra={"url": url, "attempt": attempt, "delay_s": delay, "error": str(exc)})
            sleep(delay)
