import pytest
import requests

from jobpulse.extract.errors import RetryableHTTPError
from jobpulse.extract.http import RateLimiter, get_json
from tests.fakes import FakeResponse, FakeSession


def no_sleep(_): pass


def test_returns_json_on_success():
    s = FakeSession([FakeResponse({"ok": 1})])
    assert get_json(s, "http://x", sleep=no_sleep) == {"ok": 1}


def test_retries_5xx_then_succeeds():
    s = FakeSession([FakeResponse(status_code=503), FakeResponse(status_code=500), FakeResponse({"ok": 1})])
    assert get_json(s, "http://x", sleep=no_sleep) == {"ok": 1}
    assert len(s.calls) == 3


def test_retries_connection_errors():
    s = FakeSession([requests.ConnectionError("boom"), FakeResponse({"ok": 1})])
    assert get_json(s, "http://x", sleep=no_sleep) == {"ok": 1}


def test_gives_up_after_max_attempts():
    s = FakeSession([FakeResponse(status_code=503)] * 3)
    with pytest.raises(RetryableHTTPError):
        get_json(s, "http://x", max_attempts=3, sleep=no_sleep)
    assert len(s.calls) == 3


def test_does_not_retry_client_errors():
    s = FakeSession([FakeResponse(status_code=401), FakeResponse({"ok": 1})])
    with pytest.raises(requests.HTTPError):
        get_json(s, "http://x", sleep=no_sleep)
    assert len(s.calls) == 1


def test_backoff_and_retry_after_are_used():
    delays = []
    s = FakeSession([FakeResponse(status_code=429, headers={"Retry-After": "30"}), FakeResponse({"ok": 1})])
    get_json(s, "http://x", sleep=delays.append)
    assert delays == [30.0]  # Retry-After (30) beats backoff (2)


def test_rate_limiter_spaces_calls():
    now, slept = [0.0], []

    def sleep(sec):
        slept.append(sec)
        now[0] += sec

    rl = RateLimiter(per_minute=6, clock=lambda: now[0], sleep=sleep)  # 10 s apart
    rl.wait(); now[0] += 3; rl.wait()
    assert slept == [7.0]
