"""Dead-letter sink: records that could not be ingested are kept, not dropped.

A silent drop is the worst outcome in a data pipeline: you discover the gap
weeks later when a number looks wrong. Anything that fails fetch, parse, or
validation is written here with the raw payload and the failure reason, so it
can be inspected and replayed once the bug or the upstream issue is fixed.
"""

from __future__ import annotations

import json
from pathlib import Path

from .models import DeadLetter


class DeadLetterQueue:
    """Append-only JSONL queue of failed records."""

    def __init__(self, path: Path | None = None):
        self._path = path
        self._items: list[DeadLetter] = []

    def put(self, dl: DeadLetter) -> None:
        self._items.append(dl)
        if self._path:
            with self._path.open("a") as fh:
                fh.write(dl.model_dump_json() + "\n")

    def __len__(self) -> int:
        return len(self._items)

    @property
    def items(self) -> list[DeadLetter]:
        return list(self._items)
