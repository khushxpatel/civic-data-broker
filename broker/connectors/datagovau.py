"""Connector for data.gov.au, the Australian federal open-data catalogue.

Uses the CKAN Action API (``package_search``), which is public and needs no key.
This is real, genuinely messy government metadata: inconsistent date formats,
missing publishers, datasets with no resources. The ``parse`` method is where we
absorb that mess so the rest of the system never sees it.

API: https://data.gov.au/data/api/3/action/package_search
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import datetime

import requests

from ..models import CivicRecord
from ..reliability import TransientError

BASE = "https://data.gov.au/data/api/3/action/package_search"
RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class DataGovAuConnector:
    id = "data.gov.au"
    rate_per_second = 5.0

    def __init__(self, query: str = "transport", rows: int = 25, timeout: int = 20):
        self.query = query
        self.rows = rows
        self.timeout = timeout

    def fetch_raw(self) -> Iterator[dict]:
        try:
            resp = requests.get(
                BASE,
                params={"q": self.query, "rows": self.rows},
                timeout=self.timeout,
            )
        except requests.Timeout as err:
            raise TransientError(f"timeout: {err}") from err
        except requests.RequestException as err:
            raise TransientError(f"request failed: {err}") from err

        if resp.status_code in RETRYABLE_STATUS:
            raise TransientError(f"retryable status {resp.status_code}")
        resp.raise_for_status()

        payload = resp.json()
        for pkg in payload.get("result", {}).get("results", []):
            yield pkg

    def parse(self, raw: dict) -> CivicRecord:
        # CKAN packages vary wildly. Pull what we can, leave the rest None.
        org = raw.get("organization") or {}
        return CivicRecord(
            source=self.id,
            source_id=raw["id"],  # KeyError here is a real parse failure -> DLQ
            title=raw.get("title") or raw.get("name") or "untitled",
            publisher=org.get("title"),
            url=_first_url(raw),
            updated_at=_parse_date(raw.get("metadata_modified")),
            tags=[t.get("name", "") for t in raw.get("tags", []) if t.get("name")],
        )


def _first_url(raw: dict) -> str | None:
    resources = raw.get("resources") or []
    for r in resources:
        if r.get("url"):
            return r["url"]
    landing = raw.get("name")
    return f"https://data.gov.au/dataset/{landing}" if landing else None


def _parse_date(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None  # malformed date -> drop the field, keep the record
