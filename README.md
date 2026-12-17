# E-commerce Data Pipeline

[![CI](https://github.com/White481/ecommerce-data-pipeline-v2/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/White481/ecommerce-data-pipeline-v2/actions/workflows/ci.yml)

A production-style batch pipeline on the Olist Brazilian E-commerce dataset
(~100k orders across 9 related tables, 2016-2018): Postgres warehouse,
idempotent loads, data quality checks, dbt models and Airflow orchestration.

**Status:** Phases 0-5 done (load, data quality, incremental, dbt staging and marts, Airflow), CI (Phase 6) and a local Delta Lake (Phase 7). See the roadmap for later phases.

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
python -m ingest.split_batches                # split orders into one file per day (data/landing/orders/)
python -m ingest.run --since-last             # load from the watermark up to the last day (safe to re-run)
python -m ingest.run --date 2017-11-24        # load a single day
make dbt-build   # build the dbt models and run their tests
make lake        # build the Delta Lake tables and compare them with Postgres (needs split_batches and load)
make airflow-up  # Airflow UI on http://localhost:8080 (first start builds the image)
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
| `ingest/split_batches.py` | Splits the orders CSV into one landing file per purchase day |
| `ingest/run.py` | Incremental loader for orders: one day (`--date`) or catch up from the watermark (`--since-last`) |
| `ingest/lake.py` | Delta Lake: landing files to bronze to silver, plus vacuum |
| `ingest/reconcile_lake.py` | Compares silver with `raw.orders` value by value, using DuckDB |
| `dbt/` | dbt project: staging views, marts tables and their tests; reads the same `.env` |
| `dags/ecommerce_daily.py` | Airflow DAG: `load_orders >> dbt_build` for one logical date |
| `airflow/Dockerfile` | Airflow 3.4.1 image with the pipeline in its own virtualenv |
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

## Incremental loading (Phase 3)

> **Simulated.** Olist is a fixed historical dataset, so no new data arrives.
> `ingest/split_batches.py` replays it as if the source dropped one file per day.

- **Batches by purchase day.** Orders are split on `order_purchase_timestamp`:
  it is never empty, known when the order is created, and never changes. Delivery
  dates are empty for undelivered orders, so they cannot place an order in a batch.
- **Watermark.** The latest purchase day already loaded:
  `SELECT max(order_purchase_timestamp)::date FROM raw.orders`. No separate state
  to keep in sync; an empty table starts from the first day (2016-09-04).
- **The watermark day is loaded again.** Rows can arrive late for the last
  loaded day. Re-loading it is safe because the load is an idempotent upsert:
  rows that did not change are left alone.
- **Days with no file are skipped, not failed**, so quiet days raise no false alerts.
- **Verified:** loading all 634 daily files one by one gives the same 99,441
  orders as the full load, and running it again inserts nothing.
- **Known limit:** an order only gets updated while its purchase day is re-read.
  A status that changes weeks later (e.g. `shipped` to `delivered`) is missed.
  Real sources fix this with an `updated_at` column; Olist has none.

## Transform with dbt (Phase 4)

ELT: raw data is loaded as it arrived, then cleaned inside the database by dbt.

- **Staging** is one view per raw table (7 so far): rename and cast, plus the
  `is_delivered` and `is_late` flags on orders. No joins at this layer.
- `is_late` is NULL (unknown) for orders not delivered yet, not `false`.
- Tests: `order_id` is unique and not null (the grain), `status` is one of the
  known values, and a custom test for delivered orders with no delivery date.
  Olist has 8 of those, so the test warns above 0 and fails above 20.

```mermaid
flowchart LR
  so[stg_orders] --> f[fct_orders]
  si[stg_order_items] --> f
  sp[stg_order_payments] --> f
  sc[stg_customers] --> f
  sc --> dc[dim_customers]
  so --> dc
  spr[stg_products] --> dp[dim_products]
  st[stg_product_categories] --> dp
  ss[stg_sellers] --> ds[dim_sellers]
```

| Mart | One row = | Rows |
|---|---|---|
| `fct_orders` | one order | 99,441 |
| `dim_customers` | one real person (`customer_unique_id`) | 96,096 |
| `dim_products` | one product, category in English | 32,951 |
| `dim_sellers` | one seller | 3,095 |

**Design choices**
- **Sum per order first, then join.** Joining items to payments directly
  inflates item revenue by 617,471.64 BRL (4.5%), with no error.
- **`LEFT JOIN` from orders.** 775 orders have no items and would vanish from
  an inner join.
- **Unknown is NULL, nothing is 0.** The one order with no payment row has
  `paid = NULL`; orders with no items have `items_value = 0`.
- **Customers keep the address of their most recent order.**
- **Reconciliation test:** order count, item value, freight and payments in
  `fct_orders` must equal the raw tables exactly, or the build fails.

## Orchestration with Airflow (Phase 5)

Airflow 3.4.1 runs in `standalone` mode beside Postgres. That is a learning
setup, not how production runs Airflow.

```
load_orders  >>  dbt_build
(ingest.run --date {{ ds }})   (dbt build: models + tests)
```

**Where the state lives.** Nothing in the DAG asks "what is today?":

| State | Where | Used for |
|---|---|---|
| Which day a run is for | Airflow logical date `{{ ds }}` | Backfills load the right day, not today |
| What has been loaded | Watermark in `raw.orders` | `--since-last` catch-up |
| What each load did | `audit.pipeline_runs`, `audit.rejected_rows` | Answering "what happened on the 24th?" |
| Which runs passed | Airflow's own `airflow` database | Retry, clear and rerun only what failed |

**Design choices**
- **`catchup=False`, backfill on purpose.** Unpausing must not start ~770 runs
  on a laptop. History is filled with `airflow backfill create`.
- **Retries are safe because every task is idempotent.** Re-running a day
  upserts the same rows: `inserted 0`.
- **Idempotent is not the same as safe in parallel.** A backfill ran several
  days at once and their `dbt build`s raced on `create view stg_orders`; 3 of
  6 days failed, and their retries collided again. `max_active_tis_per_dag=1`
  on `dbt_build` runs it one at a time however runs are started.
- **The pipeline has its own virtualenv in the image**, so its pinned pandas
  and dbt versions never clash with Airflow's.

**Verified:** a backfill of 2017-11-20 to 11-26 is green. After the dbt fix,
only the failed `dbt_build` tasks were cleared and re-run; the loads that had
passed were not repeated. A day with no file ends as skipped, not failed.

## Continuous integration (Phase 6)

GitHub Actions runs on every pull request and on `main`, with Python 3.12 (the
Airflow image) and 3.14 (local development), against a throwaway Postgres:

`ruff` → all tests → load sample rows with the real loader → `dbt build`

- **Sample rows, not Olist.** The dataset needs a Kaggle token, so CI uses a few
  rows per table (`tests/sample_data.py`) that include the awkward cases: an order
  with two payments, one with no items, one person with two `customer_id`s.
- **No database means failure, not skip.** Integration tests skip on a laptop
  when Postgres is off; in CI that would look like a pass.

## Lakehouse with Delta Lake (Phase 7)

The same orders, stored as files in `data/lake/` instead of a database. Only
`orders` is here, because it is the only table split into daily files.

```
landing CSV  ->  bronze (text, as it arrived)  ->  silver (typed, one row per order)
                                               ->  quarantine (bad rows + reason)
```

**Design choices**
- **Bronze replaces a whole day instead of appending.** Airflow retries, and
  appending 2017-11-24 twice stored its 1,176 orders twice.
- **Silver is a `MERGE` on `order_id` that never deletes.** If a re-sent file is
  missing an order, bronze follows the file but silver keeps the order, the same
  as the Postgres upsert.
- **Same rules, one place.** Silver reuses the pandera rules and the 5% circuit
  breaker from Phase 2.
- **New source column: kept in bronze, not used by silver.** No data is lost and
  the table people query does not change by surprise. A missing column still stops
  the file. The Postgres load is stricter and stops on both.
- **Vacuum keeps 7 days.** Every reload leaves the old files behind for time
  travel; `make lake-vacuum` deletes those unused for 7 days.

**Known trade-off: small files.** One partition per day means 634 files of about
20 KB. Compaction cannot help, because it never merges across partitions. At this
size it is fine; with more history, partition by month. Silver is not partitioned
and is a single file.

**Verified:** silver equals `raw.orders` in every column of all 99,441 rows.
Re-running a day changes nothing. After one silver value was changed by hand, the
comparison failed even though the row counts matched, and re-running the day
repaired it.

## Resetting the database

`sql/init.sql` only runs when the data volume is empty. To start over:

```bash
docker compose down -v   # -v deletes the pgdata volume and all data in it
make up
```

## Learning notes (Thai)

Step-by-step guides for each phase are in [`docs/`](docs/):
`phase-0-guide-th.md`, `phase-1-guide-th.md`, `phase-2-guide-th.md`, and the full `roadmap-th.md`.
