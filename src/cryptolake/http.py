"""HTTP layer with retries, exponential backoff and rate-limit (429) handling.

Extractors depend on the tiny ``Transport`` protocol rather than on ``requests``,
which lets tests (and the offline synthetic mode) swap the network out entirely.
"""

from __future__ import annotations

import logging
import time
from typing import Any, Callable, Protocol

import requests

log = logging.getLogger(__name__)


class ExtractError(RuntimeError):
    """Raised when a source cannot be read after all retries or returns an error payload."""


class Transport(Protocol):
    def get_json(
        self, url: str, params: dict | None = None, headers: dict | None = None
    ) -> Any: ...


class RequestsTransport:
    def __init__(
        self,
        retries: int = 5,
        backoff: float = 1.8,
        timeout: float = 30.0,
        session: requests.Session | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.retries = retries
        self.backoff = backoff
        self.timeout = timeout
        self.session = session or requests.Session()
        self.session.headers.setdefault("User-Agent", "cryptolake/1.0 (portfolio project)")
        self._sleep = sleep

    def get_json(self, url: str, params: dict | None = None, headers: dict | None = None) -> Any:
        last_error: Exception | None = None
        for attempt in range(self.retries + 1):
            try:
                resp = self.session.get(url, params=params, headers=headers, timeout=self.timeout)
            except (requests.ConnectionError, requests.Timeout) as exc:
                last_error = exc
                wait = self.backoff**attempt
                log.warning("network error on %s (attempt %d): %s", url, attempt + 1, exc)
            else:
                if resp.status_code == 429 or resp.status_code >= 500:
                    retry_after = resp.headers.get("Retry-After")
                    wait = float(retry_after) if retry_after else self.backoff**attempt
                    last_error = ExtractError(f"HTTP {resp.status_code} from {url}")
                    log.warning("HTTP %s on %s, retrying in %.1fs", resp.status_code, url, wait)
                else:
                    if resp.status_code >= 400:
                        raise ExtractError(f"HTTP {resp.status_code} from {url}: {resp.text[:200]}")
                    return resp.json()
            if attempt < self.retries:
                self._sleep(wait)
        raise ExtractError(f"giving up on {url} after {self.retries + 1} attempts: {last_error}")
