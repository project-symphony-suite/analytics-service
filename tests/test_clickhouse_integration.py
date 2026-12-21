"""Integration coverage against the local ClickHouse profile."""

import uuid
from collections.abc import Iterator

import pytest
from fastapi.testclient import TestClient

from analytics_service.app import app


@pytest.fixture
def client() -> Iterator[TestClient]:
    with TestClient(app) as test_client:
        yield test_client


@pytest.mark.integration
def test_clickhouse_ingestion_deduplicates_replayed_event(client: TestClient) -> None:
    event_type = f"phase4.clickhouse.{uuid.uuid4().hex}"
    event = {
        "event_id": f"phase4-{uuid.uuid4().hex}",
        "event_type": event_type,
        "occurred_at": "2026-12-21T12:00:00Z",
        "attributes": {"source": "local-integration-test"},
    }
    assert client.get("/ready").status_code == 200
    assert client.post("/v1/events", json=event).status_code == 202
    assert client.post("/v1/events", json=event).status_code == 202
    report = client.get("/v1/reports/events", params={"event_type": event_type})
    assert report.status_code == 200
    assert report.json() == {"eventType": event_type, "count": 1}
