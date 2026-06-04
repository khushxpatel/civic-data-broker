"""The unified record: every source, however messy, lands in this one shape.

A broker's value is that downstream consumers stop caring which government API a
record came from. Each connector is responsible for mapping its source's quirks
into ``CivicRecord``; everything after that speaks one language.
"""

from __future__ import annotations

import hashlib
from datetime import datetime, timezone

from pydantic import BaseModel, Field, HttpUrl, field_validator


class CivicRecord(BaseModel):
    """One normalised civic dataset record from any source."""

    source: str = Field(..., description="Connector id, e.g. 'data.gov.au'")
    source_id: str = Field(..., min_length=1, description="Stable id within source")
    title: str = Field(..., min_length=1, max_length=500)
    publisher: str | None = None
    url: HttpUrl | None = None
    updated_at: datetime | None = None
    tags: list[str] = Field(default_factory=list)

    @field_validator("title", "publisher")
    @classmethod
    def _strip(cls, v):
        return v.strip() if isinstance(v, str) else v

    @field_validator("updated_at")
    @classmethod
    def _tz_aware(cls, v: datetime | None) -> datetime | None:
        # Naive datetimes from different sources are a classic silent bug.
        # Force everything to UTC so dedupe and ordering are comparable.
        if v is not None and v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v

    def identity_key(self) -> str:
        """Stable cross-run identity for idempotency. Source + source id."""
        return f"{self.source}:{self.source_id}"

    def content_hash(self) -> str:
        """Hash of the meaningful content, to detect changes vs duplicates.

        Two pulls of the same record with identical content share a hash, so we
        can skip re-emitting unchanged records (idempotent ingestion) while still
        catching genuine updates.
        """
        payload = "|".join(
            [
                self.title,
                self.publisher or "",
                str(self.url or ""),
                self.updated_at.isoformat() if self.updated_at else "",
                ",".join(sorted(self.tags)),
            ]
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


class DeadLetter(BaseModel):
    """A record that could not be ingested, kept for inspection and replay."""

    source: str
    raw: dict
    error: str
    stage: str  # where it failed: 'fetch' | 'parse' | 'validate'
    occurred_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
