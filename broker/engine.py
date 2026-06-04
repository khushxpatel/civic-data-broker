"""The broker engine: orchestrates many connectors through one reliable path.

For each connector it builds an independent rate limiter and circuit breaker,
then runs every raw record through: fetch (retried) -> parse -> validate ->
dedupe -> emit. Failures at any stage are dead-lettered, not raised, so one bad
record or one flaky source never aborts the run. The engine returns a structured
report so the outcome is observable rather than guessed at.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field

from pydantic import ValidationError

from .connectors.base import Connector
from .deadletter import DeadLetterQueue
from .dedupe import SeenStore
from .models import CivicRecord, DeadLetter
from .reliability import (
    CircuitBreaker,
    RateLimiter,
    TransientError,
    retry,
)


@dataclass
class SourceReport:
    source: str
    fetched: int = 0
    emitted: int = 0
    duplicates: int = 0
    dead_lettered: int = 0
    circuit_state: str = "closed"


@dataclass
class RunReport:
    sources: dict[str, SourceReport] = field(default_factory=dict)

    @property
    def total_emitted(self) -> int:
        return sum(s.emitted for s in self.sources.values())

    @property
    def total_dead_lettered(self) -> int:
        return sum(s.dead_lettered for s in self.sources.values())

    def summary(self) -> str:
        lines = ["Broker run report:"]
        for s in self.sources.values():
            lines.append(
                f"  {s.source:>14}: fetched={s.fetched} emitted={s.emitted} "
                f"dupes={s.duplicates} dead={s.dead_lettered} "
                f"circuit={s.circuit_state}"
            )
        lines.append(f"  {'TOTAL':>14}: emitted={self.total_emitted} "
                     f"dead={self.total_dead_lettered}")
        return "\n".join(lines)


class Broker:
    def __init__(
        self,
        seen: SeenStore | None = None,
        dlq: DeadLetterQueue | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self._seen = seen or SeenStore()
        self._dlq = dlq or DeadLetterQueue()
        self._clock = clock
        self._sleep = sleep

    def run(self, connectors: list[Connector]) -> tuple[list[CivicRecord], RunReport]:
        emitted: list[CivicRecord] = []
        report = RunReport()
        for connector in connectors:
            sr = SourceReport(source=connector.id)
            report.sources[connector.id] = sr
            self._run_connector(connector, emitted, sr)
        self._seen.flush()
        return emitted, report

    def _run_connector(
        self, connector: Connector, emitted: list[CivicRecord], sr: SourceReport
    ) -> None:
        limiter = RateLimiter(
            rate=connector.rate_per_second,
            capacity=max(1.0, connector.rate_per_second),
            clock=self._clock,
            sleep=self._sleep,
        )
        breaker = CircuitBreaker(threshold=5, cooldown_seconds=30, clock=self._clock)

        # Wrap the connector's fetch in retry-with-backoff. The breaker guards
        # the whole iteration so a dead source stops fast.
        fetch = retry(sleep=self._sleep)(self._guarded_fetch)

        if not breaker.allow():
            sr.circuit_state = breaker.state
            return

        try:
            raw_records: Iterator[dict] = fetch(connector)
            breaker.record_success()
        except TransientError as err:
            breaker.record_failure()
            sr.circuit_state = breaker.state
            self._dlq.put(DeadLetter(source=connector.id, raw={}, stage="fetch",
                                     error=str(err)))
            sr.dead_lettered += 1
            return

        for raw in raw_records:
            sr.fetched += 1
            record = self._parse_and_validate(connector, raw, sr)
            if record is None:
                continue
            limiter.acquire()
            if self._seen.is_new_or_changed(record):
                emitted.append(record)
                sr.emitted += 1
            else:
                sr.duplicates += 1
        sr.circuit_state = breaker.state

    @staticmethod
    def _guarded_fetch(connector: Connector) -> list[dict]:
        # Materialise the generator inside the retry boundary so a transient
        # failure mid-stream triggers a clean retry of the whole fetch.
        return list(connector.fetch_raw())

    def _parse_and_validate(
        self, connector: Connector, raw: dict, sr: SourceReport
    ) -> CivicRecord | None:
        try:
            record = connector.parse(raw)
        except (KeyError, ValueError, TypeError) as err:
            self._dlq.put(DeadLetter(source=connector.id, raw=raw, stage="parse",
                                     error=str(err)))
            sr.dead_lettered += 1
            return None
        except ValidationError as err:
            self._dlq.put(DeadLetter(source=connector.id, raw=raw, stage="validate",
                                     error=str(err)))
            sr.dead_lettered += 1
            return None
        return record
