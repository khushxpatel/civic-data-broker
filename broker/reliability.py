"""The reliability toolkit: the patterns that keep a multi-source pull alive.

Government open-data APIs are exactly the environment these patterns exist for:
they rate-limit, they time out, they 503 under load, and one flaky source should
never sink the whole run. Each primitive here is small, dependency-free, and
unit-tested in isolation.

- ``RateLimiter``: token bucket. Smooths bursts so we stay under a source's cap.
- ``retry``: exponential backoff with jitter. Survives transient failures
  without thundering-herd retries.
- ``CircuitBreaker``: stops hammering a source that is clearly down, then probes
  for recovery. Fail fast instead of wasting the whole budget on a dead host.

Time is injected (``clock``/``sleep``) so tests run instantly and deterministically
without real wall-clock waits.
"""

from __future__ import annotations

import functools
import random
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TypeVar

T = TypeVar("T")


class RateLimiter:
    """Token-bucket limiter. Refills at ``rate`` tokens/sec up to ``capacity``."""

    def __init__(self, rate: float, capacity: float, clock: Callable[[], float],
                 sleep: Callable[[float], None]):
        self.rate = rate
        self.capacity = capacity
        self._tokens = capacity
        self._clock = clock
        self._sleep = sleep
        self._last = clock()

    def _refill(self) -> None:
        now = self._clock()
        elapsed = now - self._last
        self._tokens = min(self.capacity, self._tokens + elapsed * self.rate)
        self._last = now

    def acquire(self, tokens: float = 1.0) -> float:
        """Block until ``tokens`` are available. Returns seconds waited."""
        self._refill()
        if self._tokens >= tokens:
            self._tokens -= tokens
            return 0.0
        deficit = tokens - self._tokens
        wait = deficit / self.rate
        self._sleep(wait)
        self._refill()
        self._tokens -= tokens
        return wait


class CircuitOpenError(RuntimeError):
    """Raised when a call is attempted while the breaker is open."""


@dataclass
class CircuitBreaker:
    """Open after ``threshold`` consecutive failures; half-open after a cooldown.

    Three states:
      closed    -> calls flow; failures are counted.
      open      -> calls are rejected immediately (fail fast) until cooldown.
      half-open -> one probe allowed; success closes, failure re-opens.
    """

    threshold: int = 5
    cooldown_seconds: float = 30.0
    clock: Callable[[], float] = field(default=lambda: 0.0)

    _failures: int = 0
    _opened_at: float | None = None

    def allow(self) -> bool:
        if self._opened_at is None:
            return True  # closed
        if self.clock() - self._opened_at >= self.cooldown_seconds:
            return True  # half-open: allow a single probe
        return False  # open

    def record_success(self) -> None:
        self._failures = 0
        self._opened_at = None

    def record_failure(self) -> None:
        self._failures += 1
        if self._failures >= self.threshold:
            self._opened_at = self.clock()

    @property
    def state(self) -> str:
        if self._opened_at is None:
            return "closed"
        if self.clock() - self._opened_at >= self.cooldown_seconds:
            return "half-open"
        return "open"


# Exceptions worth retrying. A connector raises these for transient conditions.
class TransientError(RuntimeError):
    """A failure that may succeed on retry (timeout, 429, 503)."""


def retry(
    max_attempts: int = 4,
    base_delay: float = 0.5,
    max_delay: float = 8.0,
    sleep: Callable[[float], None] | None = None,
    rng: random.Random | None = None,
):
    """Decorator: retry on ``TransientError`` with exponential backoff + jitter.

    Jitter (full-jitter strategy) prevents synchronised retries from multiple
    workers hammering a recovering source at the same instant.
    """
    _sleep = sleep or (lambda s: None)
    _rng = rng or random.Random()

    def decorator(fn: Callable[..., T]) -> Callable[..., T]:
        @functools.wraps(fn)
        def wrapper(*args, **kwargs) -> T:
            last: Exception | None = None
            for attempt in range(max_attempts):
                try:
                    return fn(*args, **kwargs)
                except TransientError as err:
                    last = err
                    if attempt == max_attempts - 1:
                        break
                    ceiling = min(max_delay, base_delay * (2 ** attempt))
                    _sleep(_rng.uniform(0, ceiling))  # full jitter
            raise last  # type: ignore[misc]

        return wrapper

    return decorator
