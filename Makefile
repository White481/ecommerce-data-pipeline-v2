.PHONY: up down ps logs psql download check-db setup load runs rejects test test-unit lint dbt-debug dbt-build airflow-up airflow-down airflow-logs lake lake-vacuum

up:        ## start Postgres in the background
	docker compose up -d postgres

down:      ## stop containers (data stays in the pgdata volume)
	docker compose down

ps:
	docker compose ps

logs:
	docker compose logs -f postgres

psql:      ## open a SQL shell inside the container
	docker compose exec postgres sh -c 'psql -U $$POSTGRES_USER -d $$POSTGRES_DB'

download:  ## fetch the Olist dataset (9 CSVs) into data/olist/
	python -m ingest.download_data

check-db:  ## prove Python can reach the DB and the schemas exist
	python -m ingest.check_db

setup:     ## create the raw + audit tables (safe to re-run)
	python -m ingest.setup_db

load:      ## load all 9 Olist CSVs into raw.* (safe to re-run)
	python -m ingest.load_raw

runs:      ## show the last 20 audit rows
	docker compose exec postgres sh -c 'psql -U $$POSTGRES_USER -d $$POSTGRES_DB -c "SELECT run_id, table_name, status, rows_read, rows_rejected, rows_inserted, rows_updated, rows_unchanged, finished_at - started_at AS took FROM audit.pipeline_runs ORDER BY run_id DESC LIMIT 20"'

rejects:   ## show the last 20 quarantined rows and why
	docker compose exec postgres sh -c 'psql -U $$POSTGRES_USER -d $$POSTGRES_DB -c "SELECT run_id, table_name, row_number, left(reason, 80) AS reason FROM audit.rejected_rows ORDER BY id DESC LIMIT 20"'

test:      ## all tests (integration tests need `make up`)
	pytest -q

test-unit: ## only the tests that need no database
	pytest -q -m "not integration"

lint:
	ruff check .

# dbt reads the same .env as Python: export it, then run dbt from dbt/
DBT = set -a && . ./.env && set +a && cd dbt && dbt

dbt-debug: ## check dbt can reach the database
	$(DBT) debug --profiles-dir .

dbt-build: ## run all dbt models and tests
	$(DBT) build --profiles-dir .

airflow-up:   ## build and start Airflow (UI on http://localhost:8080)
	docker compose up -d --build airflow

airflow-down: ## stop Airflow (Postgres keeps running)
	docker compose stop airflow

airflow-logs:
	docker compose logs -f airflow

lake:      ## landing -> bronze -> silver (Delta), then compare silver with Postgres
	python -m ingest.lake --all
	python -m ingest.reconcile_lake

lake-vacuum: ## delete Delta files unused for 7 days (limits time travel to 7 days)
	python -m ingest.lake --vacuum
