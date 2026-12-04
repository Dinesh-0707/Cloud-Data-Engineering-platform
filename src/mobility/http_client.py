"""HTTP client with timeouts and exponential-backoff retries.

Retries connection errors, timeouts, 429 and 5xx responses; honours Retry-After. Client
errors (4xx except 429) fail fast because retrying them cannot succeed.
"""

from __future__ import annotations

import random
import time
from collections.abc import Callable
from typing import Any

import requests

from mobility.logging_utils import get_logger, kv

log = get_logger(__name__)

RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})


class HttpError(RuntimeError):
    def __init__(self, message: str, status: int | None = None):
        super().__init__(message)
        self.status = status


def backoff_delay(attempt: int, base: float, cap: float, rand: Callable[[], float] = random.random
                  ) -> float:
    """Exponential backoff with jitter: base * 2^(attempt-1), capped, scaled into [50%, 100%]."""
    raw = min(cap, base * (2 ** (attempt - 1)))
    return raw * (0.5 + rand() / 2)


def _retry_after(resp: requests.Response) -> float | None:
    value = resp.headers.get("Retry-After")
    if value and value.isdigit():
        return float(value)
    return None


class HttpClient:
    def __init__(
        self,
        session: requests.Session | None = None,
        *,
        timeout: tuple[float, float] = (10, 120),
        max_attempts: int = 5,
        base_delay: float = 1.0,
        max_delay: float = 60.0,
        headers: dict[str, str] | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.session = session or requests.Session()
        self.session.headers.update({"User-Agent": "nyc-mobility-lakehouse/0.1", **(headers or {})})
        self.timeout = timeout
        self.max_attempts = max_attempts
        self.base_delay = base_delay
        self.max_delay = max_delay
        self._sleep = sleep

    def request(self, method: str, url: str, **kwargs: Any) -> requests.Response:
        kwargs.setdefault("timeout", self.timeout)
        last_error: Exception | None = None
        for attempt in range(1, self.max_attempts + 1):
            delay = backoff_delay(attempt, self.base_delay, self.max_delay)
            try:
                resp = self.session.request(method, url, **kwargs)
            except (requests.ConnectionError, requests.Timeout) as exc:
                last_error = exc
            else:
                if resp.status_code < 400:
                    return resp
                if resp.status_code not in RETRYABLE_STATUS:
                    raise HttpError(
                        f"{method} {url} -> HTTP {resp.status_code}: {resp.text[:300]}",
                        resp.status_code,
                    )
                last_error = HttpError(f"{method} {url} -> HTTP {resp.status_code}",
                                       resp.status_code)
                delay = _retry_after(resp) or delay
                resp.close()
            if attempt == self.max_attempts:
                break
            log.warning(
                "HTTP request failed, retrying",
                extra=kv(url=url, attempt=attempt, max_attempts=self.max_attempts,
                         delay_s=round(delay, 2), error=str(last_error)),
            )
            self._sleep(delay)
        raise HttpError(f"{method} {url} failed after {self.max_attempts} attempts: {last_error}")

    def get_json(self, url: str, params: dict[str, Any] | None = None) -> Any:
        return self.request("GET", url, params=params).json()

    def exists(self, url: str) -> bool:
        """True if a HEAD request succeeds. CloudFront answers 403 for missing objects."""
        try:
            self.request("HEAD", url, allow_redirects=True)
            return True
        except HttpError as exc:
            if exc.status in {403, 404}:
                return False
            raise

    def stream(self, url: str) -> requests.Response:
        """GET with stream=True. The caller must close the response."""
        return self.request("GET", url, stream=True)
