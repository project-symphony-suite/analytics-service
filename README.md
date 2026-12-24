# Analytics Service

Project Symphony's Python analytics and reporting service. With `CLICKHOUSE_URL`, bounded event records append to the `domain_events_raw` ClickHouse table and reports deduplicate replayed event IDs using `ReplacingMergeTree` final reads. If the variable is omitted, the service uses an in-memory adapter for isolated development.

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

`domain_events_raw` is append-oriented and partitioned by event month. Replayed event IDs may create duplicate raw rows; `FINAL` report reads collapse them by the `event_id` sorting key. Events are immutable, synthetic in this local slice. The Kafka worker handles replay as described below. ClickHouse errors fail readiness and return `503` for ingestion/report operations.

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

## Kafka worker

Start Kafka and the local data stores, then run `make topics` in the platform repository. From this repository run the following in a separate process from the HTTP API.

```sh
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export CLICKHOUSE_URL=http://127.0.0.1:8123 CLICKHOUSE_PASSWORD=symphony_local_only
uv run --locked python -m analytics_service.worker
```

Group `ps.analytics.v1` reads `ps.booking.v1` and `ps.payment.v1`. Query `domain_events_raw FINAL` by event ID to verify a replay produced one logical event. Raw duplicates may exist until background merges. The original event ID and UTC timestamp must be immutable across replays. The worker accepts legacy events, payment details on booking creation, booking confirmation, expiry, cancellation after confirmation and payment voids. Deploy this worker before enabling saga producers. Attributes remain in the existing JSON column, so no table change is required. The live test replays a payment void and checks that the final event count still matches the unique IDs.

The worker validates v1 event metadata, keys and required payload fields and discards unknown additions. Customer IDs are omitted from the projection. Transient failures get three total attempts with exponential backoff and jitter. Malformed input and exhausted writes produce a source topic, partition, offset and reason on `ps.analytics.v1.dlq`. The worker only commits the next offset after a successful projection or acknowledged dead letter. A broker failure during publication or commit stops the worker so restart can retry the uncommitted input. Duplicate letters are possible. Deduplicate by source coordinates, investigate and replay the original event with its original key before source retention expires.

Run `make check` with the same services online. The live test creates and removes unique Kafka topics and synthetic ClickHouse rows. Tests also inject transient failures and a failed dead-letter acknowledgement. The adapter uses aiokafka 0.15.0. Its small local type stubs describe the client methods used here and must be checked when upgrading.

## Required quality checks

Run `make check` before pushing. The GitHub **Required quality** job runs
the same checks, followed by the image scan. Strict mypy and Pyright check
source, tests and coverage tooling. Ruff checks async calls and exception
handling. Pytest treats warnings as errors. Unit tests must cover more than 95% of lines and more
than 95% of branches. The gate compares unrounded counts for each metric.
Integration tests run separately against the dependencies documented above.

## Currency v1

Use exact uppercase codes from [the shared currency fixture](https://github.com/project-symphony-suite/project-symphony/blob/main/contracts/events/currency-v1.json).
Refresh the local catalog and test fixture together before enabling new codes in producers.
Legacy bookings without payment fields remain valid. Unsupported codes follow the invalid-event path.
