"""End-to-end engine tests using the deterministic flaky source.

These prove the behaviours that matter operationally: transient fetch failures
are retried and recovered, malformed records are dead-lettered (not crashed on),
and re-running is idempotent (unchanged records are not re-emitted).
"""

from __future__ import annotations

from broker.connectors.fake import FlakyConnector
from broker.deadletter import DeadLetterQueue
from broker.dedupe import SeenStore
from broker.engine import Broker


def _broker() -> Broker:
    # Inject a no-op sleep so retry/backoff/limiter never actually wait.
    return Broker(seen=SeenStore(), dlq=DeadLetterQueue(),
                  clock=lambda: 0.0, sleep=lambda s: None)


def test_recovers_from_transient_fetch_failures():
    # FlakyConnector fails its first 2 fetches, then succeeds. The engine's
    # retry should ride through that and still ingest the records.
    conn = FlakyConnector(n_records=10, fail_first_k_fetches=2,
                          bad_record_indices=())
    records, report = _broker().run([conn])
    assert report.sources["fake.flaky"].emitted == 10
    assert report.total_dead_lettered == 0


def test_malformed_records_are_dead_lettered_not_crashed():
    conn = FlakyConnector(n_records=12, fail_first_k_fetches=0,
                          bad_record_indices=(3, 7))
    records, report = _broker().run([conn])
    sr = report.sources["fake.flaky"]
    assert sr.dead_lettered == 2          # the two bad rows
    assert sr.emitted == 10               # the rest still got through
    assert len(records) == 10


def test_ingestion_is_idempotent_across_runs():
    seen = SeenStore()
    dlq = DeadLetterQueue()
    broker = Broker(seen=seen, dlq=dlq, clock=lambda: 0.0, sleep=lambda s: None)

    conn1 = FlakyConnector(n_records=5, fail_first_k_fetches=0, bad_record_indices=())
    first, r1 = broker.run([conn1])
    assert r1.total_emitted == 5

    # Second run, same data, same SeenStore -> nothing new should be emitted.
    conn2 = FlakyConnector(n_records=5, fail_first_k_fetches=0, bad_record_indices=())
    second, r2 = broker.run([conn2])
    assert r2.total_emitted == 0
    assert r2.sources["fake.flaky"].duplicates == 5


def test_changed_content_is_re_emitted():
    seen = SeenStore()
    broker = Broker(seen=seen, dlq=DeadLetterQueue(),
                    clock=lambda: 0.0, sleep=lambda s: None)

    broker.run([FlakyConnector(n_records=3, fail_first_k_fetches=0,
                               bad_record_indices=())])
    # A connector whose records have the same ids but different titles should
    # be detected as changed (content hash differs) and re-emitted.
    changed = FlakyConnector(n_records=3, fail_first_k_fetches=0,
                             bad_record_indices=())
    original_parse = changed.parse

    def mutated_parse(raw):
        raw = dict(raw, title=raw["title"] + " (updated)")
        return original_parse(raw)

    changed.parse = mutated_parse  # type: ignore[method-assign]
    _, report = broker.run([changed])
    assert report.total_emitted == 3
