# E-commerce Data Pipeline

A production-style batch pipeline on the Olist Brazilian E-commerce dataset
(~100k orders across 9 related tables, 2016-2018): Postgres warehouse,
idempotent loads, data quality checks, dbt models and Airflow orchestration.

**Status:** Phase 2 (data quality checks with pandera, quarantine, circuit breaker) done. See the roadmap for later phases.

## Quick start

Requires Docker, Python 3.11+, and `make`.

```bash
git clone <this repo> && cd <repo>
cp .env.example .env               # then set a real password in .env
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt

make up          # start Postgres 16 (creates raw / audit / staging / marts schemas)
make check-db    # verify Python can connect and the schemas exist
make download    # fetch the 9 Olist CSVs into data/olist/ (not committed; may need a Kaggle token)
make setup       # create the raw.* tables and audit.pipeline_runs (safe to re-run)
make load        # load all 9 CSVs into raw.* (safe to re-run: 2nd run = 0 inserted, 0 updated)
make runs        # see what each load did
make rejects     # see quarantined rows and why
make test lint
```

## Layout

| Path | What it is |
|---|---|
| `docker-compose.yml` | Postgres 16 with a named volume and a healthcheck |
| `sql/init.sql` | Warehouse layers, run once on first start |
| `ingest/db.py` | Builds the SQLAlchemy engine from environment variables |
| `ingest/check_db.py` | Connection and schema smoke check |
| `ingest/download_data.py` | Downloads the Olist dataset from Kaggle and checks all 9 files arrived |
| `sql/raw_tables.sql` | The 9 raw tables (primary key = grain) and `audit.pipeline_runs` |
| `ingest/tables.py` | Which CSV goes to which table, its expected header and its key |
| `ingest/setup_db.py` | Applies `sql/raw_tables.sql` |
| `ingest/validate.py` | pandera rules per table; splits each file into good and bad rows |
| `ingest/load_raw.py` | Validate, quarantine bad rows, COPY good rows into a temp stage table, check the grain, upsert, write the audit row |
| `tests/` | Unit tests, plus integration tests that run against a throwaway `<db>_test` database |

## Design notes

- **No secrets in Git.** Credentials live in `.env` (git-ignored); `.env.example` documents them.
- **Reproducible.** Pinned dependencies, Postgres in Docker, data rebuilt with one command.
- **Layered warehouse.** `raw` keeps data as it arrived, so every later layer can be rebuilt from it.

## Raw layer: grain and load strategy

| Table | One row = | Key | Strategy |
|---|---|---|---|
| `orders` | one order | `order_id` | upsert |
| `order_items` | one item line in an order | `order_id, order_item_id` | upsert |
| `order_payments` | one payment of an order | `order_id, payment_sequential` | upsert |
| `order_reviews` | one review of one order | `review_id, order_id` | upsert |
| `customers` | one customer_id (new per order) | `customer_id` | upsert |
| `sellers` | one seller | `seller_id` | upsert |
| `products` | one product | `product_id` | upsert |
| `product_category_name_translation` | one category | `product_category_name` | upsert |
| `geolocation` | one zip/lat/lng point (has exact duplicates) | none | full refresh |

Each table loads in one transaction: COPY into a temp table, fail if the key is
duplicated, then `INSERT ... ON CONFLICT DO UPDATE ... WHERE ... IS DISTINCT FROM`
so only rows that really changed are rewritten. A wrong header, duplicate key
or bad value leaves the table untouched and writes a `failed` row to
`audit.pipeline_runs` with the reason.

## Data quality (Phase 2)

Every row is validated before loading (`ingest/validate.py`), in two passes:
types first (can `price` be parsed as a number?), then rules (`price > 0`,
`review_score` between 1 and 5, `order_status` in the known list, state is two
capital letters, ...).

- **Bad rows are quarantined, not dropped:** they go to `audit.rejected_rows`
  with the reason and the original row as JSONB, and the good rows still load.
- **Circuit breaker:** if more than `MAX_REJECT_RATE` (default 5%) of a file is
  bad, nothing is loaded, because that usually means the source format changed.
- **A duplicate key still stops the file:** that means the grain is wrong,
  which is a design problem, not a bad row.

## Resetting the database

`sql/init.sql` only runs when the data volume is empty. To start over:

```bash
docker compose down -v   # -v deletes the pgdata volume and all data in it
make up
```

## Learning notes (Thai)

Step-by-step guides for each phase are in [`docs/`](docs/):
`phase-0-guide-th.md`, `phase-1-guide-th.md`, `phase-2-guide-th.md`, and the full `roadmap-th.md`.
