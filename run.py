"""CLI: run the broker across configured connectors and print a report.

Examples:
    python run.py --demo                 # offline, uses the flaky fake source
    python run.py --live --query health  # hits data.gov.au + data.nsw.gov.au
    python run.py --live --json          # emit unified records as JSON
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from broker.connectors import DataGovAuConnector, DataNswConnector, FlakyConnector
from broker.deadletter import DeadLetterQueue
from broker.dedupe import SeenStore
from broker.engine import Broker

STATE_DIR = Path(__file__).parent / ".state"


def build_connectors(args: argparse.Namespace) -> list:
    if args.demo:
        return [FlakyConnector()]
    return [
        DataGovAuConnector(query=args.query, rows=args.rows),
        DataNswConnector(query=args.query, rows=args.rows),
    ]


def main() -> int:
    parser = argparse.ArgumentParser(description="Run the civic data broker.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--demo", action="store_true",
                      help="offline run using the deterministic flaky source")
    mode.add_argument("--live", action="store_true",
                      help="hit real Australian government open-data APIs")
    parser.add_argument("--query", default="transport", help="search term for live mode")
    parser.add_argument("--rows", type=int, default=25)
    parser.add_argument("--json", action="store_true", help="print unified records")
    parser.add_argument("--no-state", action="store_true",
                        help="ignore persisted dedupe state (always emit)")
    args = parser.parse_args()

    if not args.demo and not args.live:
        args.demo = True  # safe default: runs with no network

    STATE_DIR.mkdir(exist_ok=True)
    seen = SeenStore(None if args.no_state else STATE_DIR / "seen.json")
    dlq = DeadLetterQueue(STATE_DIR / "dead_letters.jsonl")

    broker = Broker(seen=seen, dlq=dlq)
    records, report = broker.run(build_connectors(args))

    if args.json:
        print(json.dumps([r.model_dump(mode="json") for r in records], indent=2,
                         default=str))
    else:
        for r in records[:20]:
            print(f"  [{r.source}] {r.title[:70]}")
        if len(records) > 20:
            print(f"  ... and {len(records) - 20} more")

    print("\n" + report.summary())
    if dlq.items:
        print(f"\n{len(dlq.items)} record(s) dead-lettered "
              f"-> {STATE_DIR / 'dead_letters.jsonl'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
