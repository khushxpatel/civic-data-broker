"""Connector for data.nsw.gov.au, the NSW state open-data catalogue.

Also CKAN-based and public. Having a second CKAN source on a different host is
deliberate: it proves the broker unifies *independent* government catalogues
(federal + state) that share a schema but not an operator, which is exactly the
kind of integration an FDE does on a government deployment.

API: https://data.nsw.gov.au/data/api/3/action/package_search
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import datetime

import requests

from ..models import CivicRecord
from ..reliability import TransientError

BASE = "https://data.nsw.gov.au/data/api/3/action/package_search"
RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class DataNswConnector:
    id = "data.nsw.gov.au"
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

        for pkg in resp.json().get("result", {}).get("results", []):
            yield pkg

    def parse(self, raw: dict) -> CivicRecord:
        org = raw.get("organization") or {}
        resources = raw.get("resources") or []
        url = next((r["url"] for r in resources if r.get("url")), None)
        return CivicRecord(
            source=self.id,
            source_id=raw["id"],
            title=raw.get("title") or raw.get("name") or "untitled",
            publisher=org.get("title"),
            url=url,
            updated_at=_parse_date(raw.get("metadata_modified")),
            tags=[t.get("name", "") for t in raw.get("tags", []) if t.get("name")],
        )


def _parse_date(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
