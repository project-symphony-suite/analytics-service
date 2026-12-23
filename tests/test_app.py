"""HTTP tests for the Analytics Service."""

from collections.abc import Iterator

import pytest
from fastapi.testclient import TestClient

from analytics_service.app import app, validate_address


@pytest.fixture
def client() -> Iterator[TestClient]:
    with TestClient(app) as test_client:
        yield test_client


def test_health_has_request_id(client: TestClient) -> None:
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
    assert response.headers["X-Request-ID"]


def test_ready_checks_analytics_store(client: TestClient) -> None:
    response = client.get("/ready")
    assert response.status_code == 200
    assert response.json() == {"status": "ready"}


def test_metrics_uses_prometheus_text(client: TestClient) -> None:
    response = client.get("/metrics")
    assert response.status_code == 200
    assert "analytics_service_up 1" in response.text


def test_address_requires_valid_port() -> None:
    assert validate_address("localhost:8080") == "localhost:8080"


def test_synthetic_event_ingestion_and_report(client: TestClient) -> None:
    response = client.post(
        "/v1/events",
        json={
            "event_id": "evt-test-1",
            "event_type": "booking.created",
            "occurred_at": "2026-12-20T12:00:00Z",
            "attributes": {"source": "test"},
        },
    )
    assert response.status_code == 202
    report = client.get("/v1/reports/events", params={"event_type": "booking.created"})
    assert report.json()["count"] == 1


def test_synthetic_event_duplicate_is_counted_once(client: TestClient) -> None:
    event = {
        "event_id": "evt-replay-1",
        "event_type": "booking.created",
        "occurred_at": "2026-12-20T12:00:00Z",
        "attributes": {"source": "test"},
    }
    assert client.post("/v1/events", json=event).status_code == 202
    assert client.post("/v1/events", json=event).status_code == 202
    report = client.get("/v1/reports/events", params={"event_type": "booking.created"})
    assert report.json()["count"] == 1


def test_event_ingestion_rejects_unknown_fields(client: TestClient) -> None:
    response = client.post(
        "/v1/events",
        json={
            "event_id": "evt-test-2",
            "event_type": "booking.created",
            "occurred_at": "2026-12-20T12:00:00Z",
            "secret": "not-accepted",
        },
    )
    assert response.status_code == 422


def test_event_type_filter_rejects_oversized_value(client: TestClient) -> None:
    response = client.get("/v1/reports/events", params={"event_type": "a" * 101})
    assert response.status_code == 400


def test_report_without_filter_includes_all_event_types(client: TestClient) -> None:
    event = {
        "event_id": "id",
        "event_type": "booking.created",
        "occurred_at": "2026-12-20T12:00:00Z",
    }
    assert client.post("/v1/events", json=event).status_code == 202
    assert client.get("/v1/reports/events").json() == {"counts": {"booking.created": 1}}


@pytest.mark.parametrize("size,status", [(50, 202), (51, 422)])
def test_attributes_limit_is_enforced_before_ingestion(
    client: TestClient, size: int, status: int
) -> None:
    event = {
        "event_id": "at-limit",
        "event_type": "booking.created",
        "occurred_at": "2026-12-20T12:00:00Z",
        "attributes": {str(i): i for i in range(size)},
    }
    assert client.post("/v1/events", json=event).status_code == status
    counts = client.get("/v1/reports/events").json()["counts"]
    assert counts == ({"booking.created": 1} if status == 202 else {})


def test_naive_timestamp_never_reaches_sink(client: TestClient) -> None:
    event = {
        "event_id": "tz-test",
        "event_type": "booking.created",
        "occurred_at": "2026-12-20T12:00:00",
    }
    assert client.post("/v1/events", json=event).status_code == 422
    report = client.get("/v1/reports/events", params={"event_type": "booking.created"})
    assert report.json()["count"] == 0
    event["occurred_at"] += "+05:30"
    assert client.post("/v1/events", json=event).status_code == 202
