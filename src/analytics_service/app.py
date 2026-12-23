"""Operational HTTP endpoints for the analytics process."""

import json
import logging
import os
import re
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime

import httpx
from fastapi import FastAPI, HTTPException, Request, Response
from pydantic import BaseModel, ConfigDict, Field

from analytics_service.stores import (
    ClickHouseEventSink,
    EventSink,
    InMemoryEventSink,
    validate_database_name,
)

_ADDRESS_PATTERN = re.compile(r"^(?:\[[0-9a-fA-F:]+\]|[^:]+):(\d{1,5})$")


def validate_address(value: str) -> str:
    match = _ADDRESS_PATTERN.fullmatch(value)
    if match is None or not 1 <= int(match.group(1)) <= 65535:
        raise ValueError("HTTP_ADDR must be a host and port from 1 to 65535")
    return value


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        return json.dumps(
            {
                "timestamp": datetime.now(UTC).isoformat(),
                "level": record.levelname.lower(),
                "message": record.getMessage(),
                **getattr(record, "fields", {}),
            }
        )


def configure_logging() -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(logging.INFO)


configure_logging()
_logger = logging.getLogger("analytics_service")
_http_addr = validate_address(os.getenv("HTTP_ADDR", "0.0.0.0:8080"))
_ = _http_addr


class DomainEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")
    event_id: str = Field(min_length=1, max_length=100)
    event_type: str = Field(min_length=1, max_length=100, pattern=r"^[a-zA-Z0-9_.-]+$")
    occurred_at: datetime
    attributes: dict[str, str | int | float | bool | None] = Field(
        default_factory=dict, max_length=50
    )


@asynccontextmanager
async def lifespan(application: FastAPI) -> AsyncGenerator[None]:
    clickhouse_url = os.getenv("CLICKHOUSE_URL")
    if clickhouse_url:
        database = validate_database_name(os.getenv("CLICKHOUSE_DATABASE", "symphony"))
        client = httpx.AsyncClient(
            base_url=clickhouse_url.rstrip("/"),
            auth=(os.getenv("CLICKHOUSE_USER", "symphony"), os.getenv("CLICKHOUSE_PASSWORD", "")),
            timeout=3.0,
            params={"database": database},
        )
        clickhouse_sink = ClickHouseEventSink(client)
        try:
            await clickhouse_sink.initialize()
        except Exception:
            await clickhouse_sink.close()
            raise
        sink: EventSink = clickhouse_sink
    else:
        sink = InMemoryEventSink()

    application.state.event_sink = sink
    try:
        yield
    finally:
        await sink.close()


app = FastAPI(title="Project Symphony Analytics Service", version="0.1.0", lifespan=lifespan)


@app.middleware("http")
async def request_context(
    request: Request, call_next: Callable[[Request], Awaitable[Response]]
) -> Response:
    request_id = request.headers.get("X-Request-ID") or str(uuid.uuid4())
    response = await call_next(request)
    response.headers["X-Request-ID"] = request_id
    _logger.info(
        "http_request",
        extra={
            "fields": {
                "request_id": request_id,
                "method": request.method,
                "path": request.url.path,
                "status_code": response.status_code,
            }
        },
    )
    return response


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/ready")
async def ready(request: Request) -> dict[str, str]:
    sink: EventSink = request.app.state.event_sink
    try:
        await sink.ready()
    except httpx.HTTPError as error:
        raise HTTPException(status_code=503, detail="analytics store unavailable") from error
    return {"status": "ready"}


@app.get("/metrics", response_class=Response)
async def metrics() -> Response:
    body = (
        "# HELP analytics_service_up Service process is running.\n"
        "# TYPE analytics_service_up gauge\n"
        "analytics_service_up 1\n"
    )
    return Response(content=body, media_type="text/plain; version=0.0.4; charset=utf-8")


@app.post("/v1/events", status_code=202)
async def ingest_event(event: DomainEvent, request: Request) -> dict[str, str]:
    if len(event.attributes) > 50:
        raise HTTPException(status_code=400, detail="too many event attributes")
    sink: EventSink = request.app.state.event_sink
    try:
        await sink.record(event.model_dump(mode="json"))
    except httpx.HTTPError as error:
        raise HTTPException(status_code=503, detail="analytics store unavailable") from error
    return {"eventId": event.event_id, "status": "accepted"}


@app.get("/v1/reports/events")
async def event_report(request: Request, event_type: str | None = None) -> dict[str, object]:
    if event_type is not None and len(event_type) > 100:
        raise HTTPException(status_code=400, detail="invalid event type")
    sink: EventSink = request.app.state.event_sink
    try:
        counts = await sink.counts()
    except (httpx.HTTPError, ValueError) as error:
        raise HTTPException(status_code=503, detail="analytics store unavailable") from error
    if event_type is not None:
        return {"eventType": event_type, "count": counts.get(event_type, 0)}
    return {"counts": counts}
