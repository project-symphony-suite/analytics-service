"""Analytics event sink ports and storage adapters."""

import json
import re
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Protocol

import httpx
from pydantic import BaseModel, Field, StrictInt, StrictStr

Event = Mapping[str, object]


class EventSink(Protocol):
    async def record(self, event: Event) -> None: ...

    async def counts(self) -> dict[str, int]: ...

    async def ready(self) -> None: ...

    async def close(self) -> None: ...


class InMemoryEventSink:
    """Deterministic event sink for isolated local development and unit tests."""

    def __init__(self) -> None:
        self._events: dict[str, str] = {}

    async def record(self, event: Event) -> None:
        event_id = str(event["event_id"])
        event_type = str(event["event_type"])
        self._events.setdefault(event_id, event_type)

    async def counts(self) -> dict[str, int]:
        totals: dict[str, int] = {}
        for event_type in self._events.values():
            totals[event_type] = totals.get(event_type, 0) + 1
        return dict(sorted(totals.items()))

    async def ready(self) -> None:
        return None

    async def close(self) -> None:
        return None


class CountRow(BaseModel):
    event_type: StrictStr = Field(min_length=1)
    count: StrictInt | StrictStr


class ClickHouseEventSink:
    """ClickHouse append adapter with event-ID deduplication in FINAL reports."""

    table_name = "domain_events_raw"

    def __init__(self, client: httpx.AsyncClient) -> None:
        self._client = client

    async def _command(self, query: str) -> httpx.Response:
        response = await self._client.post("/", params={"query": query})
        response.raise_for_status()
        return response

    async def initialize(self) -> None:
        await self._command("""
            CREATE TABLE IF NOT EXISTS domain_events_raw (
                event_id String,
                event_type LowCardinality(String),
                occurred_at DateTime64(3, 'UTC'),
                attributes_json String,
                ingested_at DateTime64(9, 'UTC') DEFAULT now64(9)
            ) ENGINE = ReplacingMergeTree(ingested_at)
            PARTITION BY toYYYYMM(occurred_at)
            ORDER BY event_id
        """)

    async def record(self, event: Event) -> None:
        occurred_at = str(event["occurred_at"])
        parsed_timestamp = datetime.fromisoformat(occurred_at)
        clickhouse_timestamp = parsed_timestamp.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[
            :-3
        ]
        row = {
            "event_id": event["event_id"],
            "event_type": event["event_type"],
            "occurred_at": clickhouse_timestamp,
            "attributes_json": json.dumps(event.get("attributes", {}), separators=(",", ":")),
        }
        response = await self._client.post(
            "/",
            params={"query": "INSERT INTO domain_events_raw FORMAT JSONEachRow"},
            content=json.dumps(row, separators=(",", ":")).encode() + b"\n",
            headers={"Content-Type": "application/json"},
        )
        response.raise_for_status()

    async def counts(self) -> dict[str, int]:
        response = await self._command(
            "SELECT event_type, count() AS count FROM domain_events_raw FINAL "
            "GROUP BY event_type ORDER BY event_type FORMAT JSONEachRow"
        )
        counts: dict[str, int] = {}
        for line in response.text.splitlines():
            row = CountRow.model_validate_json(line)
            if not re.fullmatch(r"[0-9]+", str(row.count)):
                raise ValueError("invalid event count")
            counts[row.event_type] = int(row.count)
        return counts

    async def ready(self) -> None:
        await self._command("SELECT 1")

    async def close(self) -> None:
        await self._client.aclose()


def validate_database_name(value: str) -> str:
    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value) is None:
        raise ValueError("CLICKHOUSE_DATABASE must contain only letters, digits and underscores")
    return value
