-- Phase 1: raw layer for the 9 Olist CSVs + the audit log.
-- Run with:  make setup   (safe to run again: everything is IF NOT EXISTS)
--
-- Rules for the raw layer:
--   * One table per source file, same column names as the CSV header.
--   * The PRIMARY KEY is the grain: "one row in this table = one ...".
--     It is what makes re-loading idempotent (ON CONFLICT on this key).
--   * No foreign keys: raw keeps data as it arrived, even if an order points
--     at a missing customer. Relationships are tested later (dbt, Phase 4).
--   * Zip code prefixes are TEXT, not INTEGER, so leading zeros survive ("01037").
--   * Two metadata columns on every table:
--       _run_id    which audit.pipeline_runs row last inserted/changed this row
--       _loaded_at when that happened

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS audit;

-- Grain: one row = one order
CREATE TABLE IF NOT EXISTS raw.orders (
    order_id                      TEXT PRIMARY KEY,
    customer_id                   TEXT NOT NULL,
    order_status                  TEXT NOT NULL,
    order_purchase_timestamp      TIMESTAMP NOT NULL,
    order_approved_at             TIMESTAMP,
    order_delivered_carrier_date  TIMESTAMP,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP,
    _run_id                       BIGINT,
    _loaded_at                    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Grain: one row = one item line inside an order (order_item_id = 1, 2, 3 ...)
CREATE TABLE IF NOT EXISTS raw.order_items (
    order_id            TEXT NOT NULL,
    order_item_id       INTEGER NOT NULL,
    product_id          TEXT NOT NULL,
    seller_id           TEXT NOT NULL,
    shipping_limit_date TIMESTAMP,
    price               NUMERIC(12, 2) NOT NULL,
    freight_value       NUMERIC(12, 2) NOT NULL,
    _run_id             BIGINT,
    _loaded_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (order_id, order_item_id)
);

-- Grain: one row = one payment of an order (an order can be split across
-- a credit card and vouchers: payment_sequential = 1, 2, 3 ...)
CREATE TABLE IF NOT EXISTS raw.order_payments (
    order_id             TEXT NOT NULL,
    payment_sequential   INTEGER NOT NULL,
    payment_type         TEXT,
    payment_installments INTEGER,
    payment_value        NUMERIC(12, 2),
    _run_id              BIGINT,
    _loaded_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (order_id, payment_sequential)
);

-- Grain: one row = one review OF one order.
-- review_id alone is NOT unique in Olist (one review can be linked to
-- several orders), so the key needs both columns.
CREATE TABLE IF NOT EXISTS raw.order_reviews (
    review_id               TEXT NOT NULL,
    order_id                TEXT NOT NULL,
    review_score            INTEGER,
    review_comment_title    TEXT,
    review_comment_message  TEXT,
    review_creation_date    TIMESTAMP,
    review_answer_timestamp TIMESTAMP,
    _run_id                 BIGINT,
    _loaded_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (review_id, order_id)
);

-- Grain: one row = one customer_id. Careful: Olist gives every ORDER a new
-- customer_id; the real person is customer_unique_id (used in Phase 4).
CREATE TABLE IF NOT EXISTS raw.customers (
    customer_id              TEXT PRIMARY KEY,
    customer_unique_id       TEXT NOT NULL,
    customer_zip_code_prefix TEXT,
    customer_city            TEXT,
    customer_state           TEXT,
    _run_id                  BIGINT,
    _loaded_at               TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Grain: one row = one seller
CREATE TABLE IF NOT EXISTS raw.sellers (
    seller_id              TEXT PRIMARY KEY,
    seller_zip_code_prefix TEXT,
    seller_city            TEXT,
    seller_state           TEXT,
    _run_id                BIGINT,
    _loaded_at             TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Grain: one row = one product. The "lenght" typos are in the source file;
-- raw keeps them, staging (Phase 4) renames them.
CREATE TABLE IF NOT EXISTS raw.products (
    product_id                 TEXT PRIMARY KEY,
    product_category_name      TEXT,
    product_name_lenght        INTEGER,
    product_description_lenght INTEGER,
    product_photos_qty         INTEGER,
    product_weight_g           INTEGER,
    product_length_cm          INTEGER,
    product_height_cm          INTEGER,
    product_width_cm           INTEGER,
    _run_id                    BIGINT,
    _loaded_at                 TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Grain: one row = one Portuguese category name
CREATE TABLE IF NOT EXISTS raw.product_category_name_translation (
    product_category_name         TEXT PRIMARY KEY,
    product_category_name_english TEXT,
    _run_id                       BIGINT,
    _loaded_at                    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Grain: none. ~1M points, many exact duplicates, no column that identifies
-- a row. So no primary key and no upsert: this table is FULL REFRESH
-- (TRUNCATE + reload in one transaction), which is idempotent too.
CREATE TABLE IF NOT EXISTS raw.geolocation (
    geolocation_zip_code_prefix TEXT,
    geolocation_lat             DOUBLE PRECISION,
    geolocation_lng             DOUBLE PRECISION,
    geolocation_city            TEXT,
    geolocation_state           TEXT,
    _run_id                     BIGINT,
    _loaded_at                  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per table per run. Written in its OWN transaction, so a failed
-- load (which is rolled back) still leaves a 'failed' row explaining why.
CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
    run_id         BIGSERIAL PRIMARY KEY,
    table_name     TEXT NOT NULL,
    source_file    TEXT NOT NULL,
    load_strategy  TEXT NOT NULL,       -- upsert / full_refresh
    status         TEXT NOT NULL CHECK (status IN ('running', 'success', 'failed')),
    rows_read      INTEGER,
    rows_inserted  INTEGER,
    rows_updated   INTEGER,
    rows_unchanged INTEGER,
    error_message  TEXT,
    started_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at    TIMESTAMPTZ
);

-- ---------------------------------------------------------------------------
-- Phase 2: data quality
-- ---------------------------------------------------------------------------

-- A table that already exists is NOT changed by CREATE TABLE IF NOT EXISTS,
-- so a new column on an existing table needs its own ALTER (a tiny "migration").
ALTER TABLE audit.pipeline_runs ADD COLUMN IF NOT EXISTS rows_rejected INTEGER;

-- Quarantine: rows that failed validation, kept as they arrived (payload)
-- with the reason, instead of being dropped silently.
CREATE TABLE IF NOT EXISTS audit.rejected_rows (
    id          BIGSERIAL PRIMARY KEY,
    run_id      BIGINT NOT NULL REFERENCES audit.pipeline_runs (run_id),
    table_name  TEXT NOT NULL,
    row_number  INTEGER NOT NULL,      -- 1 = first data row after the header
    reason      TEXT NOT NULL,
    payload     JSONB NOT NULL,        -- the original row, column -> text
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS rejected_rows_run_id_idx ON audit.rejected_rows (run_id);
