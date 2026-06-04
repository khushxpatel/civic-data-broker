"""Connector contract: what every source must provide to plug into the broker.

A connector knows three things and nothing else: how to fetch its raw records,
how to map one raw record into a ``CivicRecord``, and what its rate limit is. All
the hard reliability work (retries, breaker, dedupe, dead-lettering) lives in the
engine, so adding a new government source is a small, low-risk change.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Protocol

from ..models import CivicRecord


class Connector(Protocol):
    id: str
    # Requests per second this source tolerates. The engine builds a limiter
    # from it so each source is throttled independently.
    rate_per_second: float

    def fetch_raw(self) -> Iterator[dict]:
        """Yield raw source records. May raise TransientError on flaky calls."""
        ...

    def parse(self, raw: dict) -> CivicRecord:
        """Map one raw record into the unified schema. May raise on bad data."""
        ...
