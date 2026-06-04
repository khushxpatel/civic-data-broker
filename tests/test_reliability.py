"""Tests for the reliability primitives, with injected time so they run instantly.

Each primitive is tested in isolation: the rate limiter actually waits when the
bucket is empty, retry gives up after the cap, and the circuit breaker moves
through closed -> open -> half-open correctly.
"""

from __future__ import annotations

import pytest

from broker.reliability import (
    CircuitBreaker,
    RateLimiter,
    TransientError,
    retry,
)


class FakeClock:
    """Manually-advanced clock; sleep() advances it instead of waiting."""

    def __init__(self):
        self.t = 0.0

    def now(self) -> float:
        return self.t

    def sleep(self, seconds: float) -> None:
        self.t += seconds


def test_rate_limiter_passes_when_tokens_available():
    clock = FakeClock()
    rl = RateLimiter(rate=10, capacity=10, clock=clock.now, sleep=clock.sleep)
    assert rl.acquire() == 0.0  # first token is free


def test_rate_limiter_waits_when_empty():
    clock = FakeClock()
    rl = RateLimiter(rate=1, capacity=1, clock=clock.now, sleep=clock.sleep)
    rl.acquire()                 # drains the single token
    waited = rl.acquire()        # must wait ~1s for a refill
    assert waited == pytest.approx(1.0, abs=0.01)


def test_retry_succeeds_after_transient_failures():
    attempts = {"n": 0}

    @retry(max_attempts=4, sleep=lambda s: None)
    def flaky():
        attempts["n"] += 1
        if attempts["n"] < 3:
            raise TransientError("boom")
        return "ok"

    assert flaky() == "ok"
    assert attempts["n"] == 3


def test_retry_gives_up_after_max_attempts():
    @retry(max_attempts=3, sleep=lambda s: None)
    def always_fails():
        raise TransientError("nope")

    with pytest.raises(TransientError):
        always_fails()


def test_circuit_breaker_opens_after_threshold():
    clock = FakeClock()
    cb = CircuitBreaker(threshold=3, cooldown_seconds=30, clock=clock.now)
    for _ in range(3):
        assert cb.allow()
        cb.record_failure()
    assert cb.state == "open"
    assert not cb.allow()  # fail fast


def test_circuit_breaker_half_opens_after_cooldown():
    clock = FakeClock()
    cb = CircuitBreaker(threshold=1, cooldown_seconds=10, clock=clock.now)
    cb.record_failure()
    assert cb.state == "open"
    clock.t += 11
    assert cb.allow()            # half-open: one probe permitted
    assert cb.state == "half-open"
    cb.record_success()
    assert cb.state == "closed"  # recovery closes it
