from email.utils import format_datetime
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

import pytest
import requests

from reliability import TokenBucketRateLimiter, parse_retry_after, retry_get


def test_parse_retry_after_seconds_and_cap():
    assert parse_retry_after({"Retry-After": "7"}) == 7.0
    assert parse_retry_after({"retry-after": "500"}, max_backoff=30.0) == 30.0


def test_parse_retry_after_http_date():
    now = datetime(2026, 6, 1, 12, 0, 0, tzinfo=timezone.utc)
    target = now + timedelta(seconds=12)
    delay = parse_retry_after({"Retry-After": format_datetime(target, usegmt=True)}, now=now.timestamp())
    assert 11.0 <= delay <= 13.0


def test_parse_github_ratelimit_headers():
    now = 1_700_000_000.0
    headers = {"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": str(int(now + 15))}
    assert parse_retry_after(headers, now=now) == 15.0
    assert parse_retry_after({"X-RateLimit-Remaining": "10", "X-RateLimit-Reset": str(int(now + 15))}, now=now) is None


def test_retry_get_honors_retry_after_on_429():
    err_resp = Mock(status_code=429, headers={"Retry-After": "5"})
    http_err = requests.HTTPError("429 Too Many Requests", response=err_resp)
    err_resp.raise_for_status.side_effect = http_err
    ok_resp = Mock(status_code=200, headers={})
    get = Mock(side_effect=[err_resp, ok_resp])
    sleep = Mock()

    res = retry_get("https://example.com", get=get, sleep=sleep)
    assert res is ok_resp
    assert sleep.call_count == 1
    assert sleep.call_args.args[0] == 5.0


def test_retry_get_does_not_retry_404():
    not_found = Mock(status_code=404, headers={})
    not_found.raise_for_status.side_effect = requests.HTTPError("404", response=not_found)
    get = Mock(return_value=not_found)
    sleep = Mock()

    with pytest.raises(requests.HTTPError):
        retry_get("https://example.com", get=get, sleep=sleep)
    assert get.call_count == 1
    assert sleep.call_count == 0


def test_token_bucket_rate_limiter_paces_after_burst():
    now = [0.0]

    def clock():
        return now[0]

    def fake_sleep(seconds):
        now[0] += seconds

    limiter = TokenBucketRateLimiter(rate_per_sec=2.0, burst=2, clock=clock, sleep=fake_sleep)
    assert limiter.acquire() == 0.0
    assert limiter.acquire() == 0.0
    waited = limiter.acquire()
    assert waited == pytest.approx(0.5, rel=1e-3)
