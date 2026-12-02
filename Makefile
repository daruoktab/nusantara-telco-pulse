.PHONY: sync test lint fetch-daily fetch-ookla load-bq dbt-build dbt-docs airflow-up airflow-down

sync:
	uv sync

test:
	uv run pytest

lint:
	uv run ruff check .

fetch-daily:
	uv run python -m ingest.fetch_ioda --start-date 2026-11-25 --days 7
	uv run python -m ingest.fetch_peering_ripestat --date 2026-12-01

fetch-ookla:
	uv run python -m ingest.fetch_ookla --quarter-date 2026-07-01

load-bq:
	uv run python -m ingest.load_bigquery --mode all --quarter-date 2026-07-01

dbt-build:
	uv run dbt build --project-dir transform --profiles-dir transform

dbt-docs:
	uv run dbt docs generate --project-dir transform --profiles-dir transform

airflow-up:
	docker compose -f infra/airflow/docker-compose.yml up -d --build

airflow-down:
	docker compose -f infra/airflow/docker-compose.yml down
