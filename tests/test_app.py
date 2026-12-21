"""Unit tests for the analytics operational endpoints."""

import pytest
from fastapi.testclient import TestClient

from analytics_service.app import app, validate_address

client = TestClient(app)


@pytest.mark.integration
def test_health_has_request_id() -> None:
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
    assert response.headers["X-Request-ID"]


def test_ready_is_process_only() -> None:
    response = client.get("/ready")
    assert response.status_code == 200
    assert response.json() == {"status": "ready", "scope": "process-only"}


def test_metrics_uses_prometheus_text() -> None:
    response = client.get("/metrics")
    assert response.status_code == 200
    assert "analytics_service_up 1" in response.text


def test_address_requires_valid_port() -> None:
    assert validate_address("localhost:8080") == "localhost:8080"


def test_synthetic_event_ingestion_and_report() -> None:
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
    assert (
        client.get("/v1/reports/events", params={"event_type": "booking.created"}).json()["count"]
        >= 1
    )


def test_event_ingestion_rejects_unknown_fields() -> None:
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
