from email.utils import parsedate_to_datetime
import random
import threading
import time
from datetime import datetime, timezone
import requests

from contracts import validate_event_record

TRANSIENT_STATUS_CODES = frozenset({429, 500, 502, 503, 504})
MAX_BACKOFF_SECONDS = 60.0


def validate(row):
    return validate_event_record(row)


class TokenBucketRateLimiter:
    """Thread-safe token bucket limiter for polite API / archive requests."""

    def __init__(
        self,
        rate_per_sec: float = 5.0,
        burst: int = 10,
        clock=time.monotonic,
        sleep=time.sleep,
    ):
        if rate_per_sec <= 0 or burst < 1:
            raise ValueError("rate_per_sec must be > 0 and burst >= 1")
        self.rate_per_sec = float(rate_per_sec)
        self.burst = float(burst)
        self.tokens = float(burst)
        self.clock = clock
        self.sleep = sleep
        self.last_refill = clock()
        self._lock = threading.Lock()

    def acquire(self, tokens: float = 1.0) -> float:
        waited = 0.0
        while True:
            with self._lock:
                now = self.clock()
                elapsed = max(0.0, now - self.last_refill)
                self.tokens = min(self.burst, self.tokens + elapsed * self.rate_per_sec)
                self.last_refill = now
                if self.tokens >= tokens:
                    self.tokens -= tokens
                    return waited
                needed = (tokens - self.tokens) / self.rate_per_sec
            self.sleep(needed)
            waited += needed


def parse_retry_after(headers, now: float | None = None, max_backoff: float = MAX_BACKOFF_SECONDS) -> float | None:
    if not headers or not isinstance(headers, (dict, requests.structures.CaseInsensitiveDict)):
        return None
    # Case-insensitive lookup for plain dicts and requests CaseInsensitiveDict
    lower = {str(k).lower(): v for k, v in headers.items()}
    retry_after = lower.get("retry-after")
    if retry_after is not None:
        raw = str(retry_after).strip()
        try:
            delay = float(raw)
            return max(0.0, min(delay, max_backoff))
        except ValueError:
            try:
                dt = parsedate_to_datetime(raw)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                ref = now if now is not None else time.time()
                return max(0.0, min(dt.timestamp() - ref, max_backoff))
            except (TypeError, ValueError):
                pass
    remaining = lower.get("x-ratelimit-remaining")
    reset = lower.get("x-ratelimit-reset")
    if remaining is not None and str(remaining).strip() == "0" and reset is not None:
        try:
            reset_ts = float(str(reset).strip())
            ref = now if now is not None else time.time()
            return max(0.0, min(reset_ts - ref, max_backoff))
        except ValueError:
            pass
    return None


def retry_get(
    url,
    attempts=4,
    sleep=time.sleep,
    get=requests.get,
    headers=None,
    jitter=0.0,
    rate_limiter=None,
    max_backoff=MAX_BACKOFF_SECONDS,
):
    if attempts < 1:
        raise ValueError("attempts must be positive")
    for i in range(attempts):
        if rate_limiter is not None:
            rate_limiter.acquire()
        response = None
        try:
            kwargs = {"stream": True, "timeout": (15, 120)}
            if headers:
                kwargs["headers"] = headers
            response = get(url, **kwargs)
            if response.status_code in TRANSIENT_STATUS_CODES:
                try:
                    response.raise_for_status()
                finally:
                    response.close()
            try:
                response.raise_for_status()
            except requests.HTTPError:
                response.close()
                raise
            return response
        except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as exc:
            if isinstance(exc, requests.HTTPError) and (
                exc.response is None or exc.response.status_code not in TRANSIENT_STATUS_CODES
            ):
                raise
            if i == attempts - 1:
                raise
            resp_headers = None
            if isinstance(exc, requests.HTTPError) and exc.response is not None:
                resp_headers = getattr(exc.response, "headers", None)
            elif response is not None:
                resp_headers = getattr(response, "headers", None)
            header_delay = parse_retry_after(resp_headers, max_backoff=max_backoff)
            base_delay = header_delay if header_delay is not None else min(float(2**i), max_backoff)
            if jitter > 0.0:
                base_delay = min(max_backoff, base_delay + random.uniform(0.0, jitter * max(1.0, base_delay)))
            sleep(base_delay)
