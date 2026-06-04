"""A deterministic, deliberately flaky source for offline demos and tests.

Real government APIs misbehave in specific ways: they rate-limit, they time out,
they occasionally return a malformed record. This connector reproduces all of
those on a fixed schedule (seeded, so behaviour is reproducible) so the broker's
reliability machinery can be exercised without touching the network or waiting
on a real outage. It is the single most useful test fixture in the project.
"""

from __future__ import annotations

import random
from collections.abc import Iterator

from ..reliability import TransientError


class FlakyConnector:
    """Emits N records, with configurable transient failures and bad rows."""

    id = "fake.flaky"
    rate_per_second = 100.0

    def __init__(
        self,
        n_records: int = 20,
        fail_first_k_fetches: int = 2,
        bad_record_indices: tuple[int, ...] = (3, 11),
        seed: int = 1,
    ):
        self.n_records = n_records
        self.fail_first_k_fetches = fail_first_k_fetches
        self.bad_record_indices = set(bad_record_indices)
        self._fetch_calls = 0
        self._rng = random.Random(seed)

    def fetch_raw(self) -> Iterator[dict]:
        self._fetch_calls += 1
        # First k fetch attempts fail transiently, proving retry works before
        # the source "recovers".
        if self._fetch_calls <= self.fail_first_k_fetches:
            raise TransientError(
                f"simulated 503 (attempt {self._fetch_calls})"
            )
        for i in range(self.n_records):
            if i in self.bad_record_indices:
                # A malformed row: missing the required id. Should be dead-
                # lettered at parse, not crash the run.
                yield {"title": f"broken record {i}", "no_id": True}
            else:
                yield {
                    "id": f"fake-{i}",
                    "title": f"Dataset {i}",
                    "publisher": "Test Agency",
                    "modified": "2026-01-01T00:00:00Z",
                }

    def parse(self, raw: dict):
        from datetime import datetime

        from ..models import CivicRecord

        return CivicRecord(
            source=self.id,
            source_id=raw["id"],  # missing on bad rows -> KeyError -> DLQ
            title=raw["title"],
            publisher=raw.get("publisher"),
            updated_at=datetime.fromisoformat(
                raw["modified"].replace("Z", "+00:00")
            ),
        )
