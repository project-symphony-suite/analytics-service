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
