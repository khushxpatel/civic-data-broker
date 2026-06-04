"""Idempotency: never emit the same unchanged record twice.

Re-running the broker should be safe and cheap. We track each record's identity
key and the content hash we last saw for it. A record is emitted only when it is
new or its content actually changed. The store is a simple JSON file so state
survives across runs without a database; swapping in Redis/DynamoDB is a one-
class change behind the same interface.
"""

from __future__ import annotations

import json
from pathlib import Path

from .models import CivicRecord


class SeenStore:
    """Maps identity_key -> last content_hash. Persisted as JSON."""

    def __init__(self, path: Path | None = None):
        self._path = path
        self._seen: dict[str, str] = {}
        if path and path.exists():
            self._seen = json.loads(path.read_text())

    def is_new_or_changed(self, record: CivicRecord) -> bool:
        key = record.identity_key()
        new_hash = record.content_hash()
        previous = self._seen.get(key)
        if previous == new_hash:
            return False  # seen this exact content already; skip
        self._seen[key] = new_hash
        return True

    def flush(self) -> None:
        if self._path:
            self._path.write_text(json.dumps(self._seen, indent=2))

    def __len__(self) -> int:
        return len(self._seen)
