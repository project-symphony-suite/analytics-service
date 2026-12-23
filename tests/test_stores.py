"""ClickHouse and in-memory adapter unit tests."""

import asyncio

import httpx
import pytest

from analytics_service.stores import ClickHouseEventSink, InMemoryEventSink, validate_database_name


def test_in_memory_sink_deduplicates_event_ids() -> None:
    async def exercise() -> None:
        sink = InMemoryEventSink()
        event = {"event_id": "evt-1", "event_type": "booking.created"}
        await sink.record(event)
        await sink.record(event)
        assert await sink.counts() == {"booking.created": 1}

    asyncio.run(exercise())


def test_clickhouse_adapter_creates_table_inserts_and_reports() -> None:
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if "FORMAT JSONEachRow" in request.url.params.get("query", ""):
            return httpx.Response(200, text='{"event_type":"booking.created","count":1}\n')
        return httpx.Response(200, text="1\n")

    async def exercise() -> None:
        client = httpx.AsyncClient(
            base_url="http://clickhouse.test",
            transport=httpx.MockTransport(respond),
        )
        sink = ClickHouseEventSink(client)
        await sink.initialize()
        await sink.record(
            {
                "event_id": "evt-1",
                "event_type": "booking.created",
                "occurred_at": "2026-12-20T17:30:00+05:30",
                "attributes": {"source": "test"},
            }
        )
        assert await sink.counts() == {"booking.created": 1}
        await sink.ready()
        await sink.close()

    asyncio.run(exercise())
    assert "ReplacingMergeTree" in requests[0].url.params["query"]
    assert requests[1].content.startswith(b'{"event_id":"evt-1"')
    assert b'"occurred_at":"2026-12-20 12:00:00.000"' in requests[1].content
    assert "FINAL" in requests[2].url.params["query"]


def test_database_name_validation_rejects_sql() -> None:
    assert validate_database_name("symphony_analytics") == "symphony_analytics"
    with pytest.raises(ValueError, match="CLICKHOUSE_DATABASE"):
        validate_database_name("symphony; DROP DATABASE symphony")
