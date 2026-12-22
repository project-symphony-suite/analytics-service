# Analytics Service

Project Symphony's Python analytics and reporting service. With `CLICKHOUSE_URL`, bounded event records append to the `domain_events_raw` ClickHouse table and reports deduplicate replayed event IDs using `ReplacingMergeTree` final reads. If the variable is omitted, the service uses an in-memory adapter for isolated development. Kafka ingestion remains Phase 5 work.

## Requirements

- Python 3.12.12 (`.python-version`)
- uv 0.12.8, Gitleaks 8.30.1
- Docker for container builds

Install Ruff 0.14.10, mypy 1.19.1, and pip-audit 2.10.0 with `uv tool install`. Install Gitleaks 8.30.1 using your platform package manager.

## Run locally

```sh
uv sync --locked
cp .env.example .env
set -a && . ./.env && set +a
uv run --locked python -m analytics_service
```

The server listens on `HTTP_ADDR` (default `0.0.0.0:8080`). The example ClickHouse values target the local Compose profile; replace credentials outside local development. `.env` is ignored by Git.

## Endpoints

- `GET /health`: process health
- `GET /ready`: process and configured ClickHouse readiness.
- `GET /metrics`: Prometheus text format
- `POST /v1/events`: appends a bounded event envelope with `event_id`, `event_type`, `occurred_at`, and scalar `attributes`.
- `GET /v1/reports/events`: reports event counts, deduplicated by event ID, optionally filtered by `event_type`.

`domain_events_raw` is append-oriented and partitioned by event month. Replayed event IDs may create duplicate raw rows; `FINAL` report reads collapse them by the `event_id` sorting key. Events are immutable, synthetic in this local slice, and Kafka replay/offset handling is deferred to Phase 5. ClickHouse errors fail readiness and return `503` for ingestion/report operations.

Responses include `X-Request-ID`; request logs use JSON and include the ID, method, path and status.

## Quality gates

Run `make hooks` once per checkout, then `make check`. The standard commands are `fmt`, `fmt-check`, `lint`, `typecheck`, `test`, `test-integration`, `build`, `scan`, and `check`. Integration tests use synthetic data and require the local ClickHouse Compose service.

## Container

```sh
docker build -t analytics-service:local .
docker run --rm -p 8080:8080 analytics-service:local
```

## Pull request checks

GitHub runs `Required quality` on pull requests and merge groups using `make check` with disposable service containers. Locally, run the same checks with the dependencies above, then run `bash scripts/scan-image.sh` with Docker running. Docker pulls Trivy 0.69.3 automatically. A high or critical image vulnerability or a scan failure blocks this check. Fix the underlying issue and rerun the checks before merging.
