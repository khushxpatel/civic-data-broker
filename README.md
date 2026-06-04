# 🏛️ Civic Data Broker

**A resilient ingestion engine that unifies multiple Australian government
open-data APIs into one normalised feed, built around the reliability patterns
that keep a multi-source pull alive when individual sources misbehave.**

Pulls from federal (`data.gov.au`) and NSW state (`data.nsw.gov.au`) catalogues
today; adding a new government source is a ~40-line connector. Every reliability
primitive (rate limiting, retry with jittered backoff, circuit breaking,
idempotent dedupe, dead-lettering) is small, isolated, and unit-tested with
injected time so the suite runs in under a second and never hits the network.

> Built by [@khushxpatel](https://github.com/khushxpatel)

---

## Why this exists

Government data lives in dozens of independent catalogues that share a schema but
not an operator. Integrating them is classic forward-deployed work: the sources
rate-limit, time out, 503 under load, and occasionally hand you a malformed
record. The interesting engineering is not the HTTP call, it is making the whole
run **survivable** so one flaky source or one bad row never sinks the batch, and
**idempotent** so you can re-run it safely.

## Architecture

```
  data.gov.au   data.nsw.gov.au   (+ any new connector)
       │               │
       ▼               ▼
  ┌───────────────────────────────────────────────────────┐
  │ Broker engine  (per-source, independent)              │
  │                                                        │
  │  fetch ── retry(backoff+jitter) ── circuit breaker     │
  │    │                                                   │
  │    ▼                                                   │
  │  parse ──► validate (Pydantic) ──► dedupe (content hash)│
  │    │            │                       │              │
  │    ▼            ▼                       ▼              │
  │  rate-limited emit            ┌──────────────────┐     │
  │                               │ dead-letter queue│     │
  │  (nothing is ever silently    │ (raw + reason +  │     │
  │   dropped)                    │  stage, for replay)│   │
  └───────────────────────────────────────────────────────┘
       │
       ▼
  unified CivicRecord stream  ──►  JSON / downstream sink
```

Each source gets its **own** rate limiter and circuit breaker, so a degraded
state catalogue cannot throttle or trip the federal one.

## The reliability patterns (and where they live)

| Pattern | File | What it prevents |
|---------|------|------------------|
| Token-bucket rate limiting | `reliability.py::RateLimiter` | tripping a source's request cap |
| Retry w/ exponential backoff + **full jitter** | `reliability.py::retry` | transient blips killing a run; thundering-herd retries |
| Circuit breaker (closed→open→half-open) | `reliability.py::CircuitBreaker` | hammering a source that is clearly down |
| Schema validation | `models.py::CivicRecord` | malformed data reaching consumers |
| Idempotent dedupe (identity key + content hash) | `dedupe.py::SeenStore` | re-emitting unchanged records on re-run |
| Dead-letter queue | `deadletter.py` | silent data loss; un-debuggable gaps |

Time is **injected** (`clock`/`sleep`) throughout, so tests exercise a 1-second
rate-limit wait or a 30-second circuit cooldown instantly and deterministically.

## Run it in 60 seconds (offline, no network)

```bash
pip install -r requirements.txt

# Deterministic flaky source: fails its first 2 fetches, emits 2 malformed rows.
# Watch the engine retry through the failures and dead-letter the bad rows.
python run.py --demo
```

Output:

```
Broker run report:
      fake.flaky: fetched=20 emitted=18 dupes=0 dead=2 circuit=closed
           TOTAL: emitted=18 dead=2
```

## Run it live against real Australian government data

```bash
python run.py --live --query "public transport" --rows 10
python run.py --live --query health --json     # unified records as JSON
```

```
  [data.gov.au]     Public Transport - Timetables - Complete - GTFS
  [data.nsw.gov.au] Public Transport - Realtime - Alerts
  ...
     data.gov.au: fetched=10 emitted=10 dupes=0 dead=0 circuit=closed
  data.nsw.gov.au: fetched=10 emitted=10 dupes=0 dead=0 circuit=closed
```

Re-run the same command and watch the dedupe layer report the records as
duplicates instead of re-emitting them (idempotency in action).

## Adding a government source

Implement two methods and drop the file in `broker/connectors/`:

```python
class MyConnector:
    id = "my.source"
    rate_per_second = 5.0

    def fetch_raw(self) -> Iterator[dict]:
        ...   # raise TransientError on timeouts / 429 / 5xx

    def parse(self, raw: dict) -> CivicRecord:
        ...   # map into the unified schema; raise on un-mappable data
```

The engine handles retries, breaking, rate limiting, dedupe, and dead-lettering
for you. That separation is the point: new sources are low-risk, small diffs.

## Tests

```bash
python -m pytest -q
```

Covers each primitive in isolation (limiter waits, retry recovers then gives up,
breaker transitions) plus engine-level behaviours: transient-failure recovery,
malformed-record dead-lettering, and cross-run idempotency. CI runs the suite
and a demo smoke test on every push.

## Design choices worth calling out

- **Per-source isolation.** Independent limiter + breaker per connector; one bad
  source is contained.
- **Nothing is silently dropped.** Every failure is dead-lettered with its raw
  payload, failure stage, and reason, so gaps are debuggable and replayable.
- **Idempotent by content, not just identity.** Re-runs skip unchanged records
  but still catch genuine updates (the content hash changes).
- **Testable time.** Injected clock/sleep means reliability logic is verified in
  milliseconds, not by waiting on real backoffs.

## Roadmap

- Async fetching with a shared concurrency cap across sources
- Persistent breaker/limiter state across process restarts
- Dead-letter replay command
- More connectors: ABS Data API, Bureau of Meteorology, data.vic / data.qld

---

_Data © the respective Australian government agencies, used under their open-data
licences._
