# Analytics Service

Project Symphony's Python analytics and reporting service. Phase 3 provides validated synthetic event ingestion and in-memory event count reports. Events and counts are lost on restart; Kafka ingestion and ClickHouse storage remain Phase 4/5 integrations.

## Requirements

- Python 3.12.12 (`.python-version`)
- uv 0.9.18, Gitleaks 8.30.1
- Docker for container builds

Install Ruff 0.14.10, mypy 1.19.1, and pip-audit 2.10.0 with `uv tool install`. Install Gitleaks 8.30.1 using your platform package manager.

## Run locally

```sh
uv sync --locked
cp .env.example .env
set -a && . ./.env && set +a
uv run --locked python -m analytics_service
```

The server listens on `HTTP_ADDR` (default `0.0.0.0:8080`). Keep real credentials out of `.env.example`; `.env` is ignored by Git.

## Endpoints

- `GET /health`: process health
- `GET /ready`: process-only readiness; ClickHouse/Kafka checks will be added with those integrations.
- `GET /metrics`: Prometheus text format
- `POST /v1/events`: accepts a bounded event envelope with `event_id`, `event_type`, `occurred_at`, and scalar `attributes`.
- `GET /v1/reports/events`: reports in-memory event counts, optionally filtered by `event_type`.

Responses include `X-Request-ID`; request logs use JSON and include the ID, method, path and status.

## Quality gates

Run `make hooks` once per checkout, then `make check`. The standard commands are `fmt`, `fmt-check`, `lint`, `typecheck`, `test`, `test-integration`, `build`, `scan`, and `check`. Integration tests use synthetic data and local fakes; no live providers are called.

## Container

```sh
docker build -t analytics-service:local .
docker run --rm -p 8080:8080 analytics-service:local
```
