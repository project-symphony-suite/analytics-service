"""Check actual module entry points without opening network listeners."""

import runpy
import sys
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from fastapi.testclient import TestClient

from analytics_service.app import app, validate_address


def test_launch_only_when_executed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HTTP_ADDR", "127.0.0.1:8765")
    with patch("uvicorn.run") as serve:
        runpy.run_module("analytics_service.__main__")
        serve.assert_not_called()
        runpy.run_module("analytics_service.__main__", run_name="__main__")
        serve.assert_called_once_with("analytics_service.app:app", host="127.0.0.1", port=8765)


@pytest.mark.parametrize("address", ["localhost", "localhost:0", "localhost:65536"])
def test_reject_invalid_bind_address(address: str) -> None:
    with pytest.raises(ValueError, match="HTTP_ADDR"):
        validate_address(address)


def test_store_failure_closes_client(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CLICKHOUSE_URL", "http://analytics.test")
    database = AsyncMock()
    database.post.side_effect = httpx.ConnectError("unreachable")
    with (
        patch("analytics_service.app.httpx.AsyncClient", return_value=database),
        pytest.raises(httpx.ConnectError),
        TestClient(app),
    ):
        pytest.fail("startup should fail before accepting requests")
    database.aclose.assert_awaited_once()


def test_store_outage_returns_unavailable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CLICKHOUSE_URL", "http://analytics.test")
    database = AsyncMock()
    database.post.return_value = httpx.Response(
        200, request=httpx.Request("POST", "http://analytics.test")
    )
    with (
        patch("analytics_service.app.httpx.AsyncClient", return_value=database),
        TestClient(app) as client,
    ):
        database.post.side_effect = httpx.ReadTimeout("timed out")
        assert client.get("/ready").status_code == 503
        assert client.get("/v1/reports/events").status_code == 503
        event = {
            "event_id": "id",
            "event_type": "booking.created",
            "occurred_at": "2026-12-20T12:00:00Z",
        }
        assert client.post("/v1/events", json=event).status_code == 503
        assert client.get("/health").status_code == 200
    database.aclose.assert_awaited_once()


def test_worker_cli_requires_store_url(monkeypatch: pytest.MonkeyPatch) -> None:
    # The worker is already imported by unit tests. Run it as a fresh CLI module.
    module = "analytics_service.worker"
    monkeypatch.delitem(sys.modules, module, raising=False)
    monkeypatch.delenv("CLICKHOUSE_URL", raising=False)
    with pytest.raises(KeyError, match="CLICKHOUSE_URL"):
        runpy.run_module(module, run_name="__main__")
