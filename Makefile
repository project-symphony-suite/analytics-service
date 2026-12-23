.PHONY: fmt fmt-check lint typecheck test test-integration build scan check hooks

fmt:
	uv run --locked ruff format .

fmt-check:
	uv run --locked ruff format --check .

lint:
	uv run --locked ruff check .

typecheck:
	uv run --locked mypy src tests scripts
	uv run --locked pyright --warnings

test:
	uv run --locked pytest -m 'not integration' --cov=analytics_service --cov-fail-under=95
	uv run --locked coverage json -o - | uv run --locked python scripts/coverage_gate.py

test-integration:
	CLICKHOUSE_URL="$${CLICKHOUSE_URL:-http://127.0.0.1:8123}" CLICKHOUSE_DATABASE="$${CLICKHOUSE_DATABASE:-symphony}" CLICKHOUSE_USER="$${CLICKHOUSE_USER:-symphony}" CLICKHOUSE_PASSWORD="$${CLICKHOUSE_PASSWORD:-symphony_local_only}" uv run --locked pytest -m integration

build:
	uv build

scan:
	uv run --locked pip-audit
	gitleaks dir . --no-banner

check: fmt-check lint typecheck test test-integration build scan

hooks:
	git config core.hooksPath .githooks
