"""Integration tests: load small fake Olist files into a real (test) Postgres.

These prove the Phase 1 Definition of Done:
  * load twice -> same row counts, second run changes nothing
  * delete some rows -> load again -> they come back
  * a bad file changes nothing (all-or-nothing) and leaves a 'failed' audit row
"""

import pytest
from sqlalchemy import text

from ingest import load_raw
from ingest.load_raw import load_table
from ingest.tables import TABLES, TABLES_BY_NAME
from tests.conftest import write_csv
from tests.sample_data import ROWS

pytestmark = pytest.mark.integration

@pytest.fixture
def data_dir(tmp_path):
    for spec in TABLES:
        write_csv(tmp_path / spec.file, spec.columns, ROWS[spec.name])
    # the real translation file starts with a BOM
    f = tmp_path / TABLES_BY_NAME["product_category_name_translation"].file
    f.write_bytes(b"\xef\xbb\xbf" + f.read_bytes())
    return tmp_path


def load_all(engine, data_dir):
    return {spec.name: load_table(engine, spec, data_dir) for spec in TABLES}


def counts(engine):
    with engine.connect() as conn:
        return {
            t.name: conn.execute(text(f"SELECT COUNT(*) FROM raw.{t.name}")).scalar_one()
            for t in TABLES
        }


def test_first_load_inserts_every_row(clean_db, data_dir):
    results = load_all(clean_db, data_dir)
    for name, r in results.items():
        assert r.status == "success", r.error
        assert r.rows_inserted == len(ROWS[name])
    assert counts(clean_db) == {name: len(rows) for name, rows in ROWS.items()}


def test_values_survive_the_round_trip(clean_db, data_dir):
    load_all(clean_db, data_dir)
    with clean_db.connect() as conn:
        assert conn.execute(text(
            "SELECT customer_zip_code_prefix FROM raw.customers WHERE customer_id = 'c1'"
        )).scalar_one() == "01037"
        assert conn.execute(text(
            "SELECT order_delivered_customer_date FROM raw.orders WHERE order_id = 'o3'"
        )).scalar_one() is None
        assert "\n" in conn.execute(text(
            "SELECT review_comment_message FROM raw.order_reviews "
            "WHERE review_id = 'r2' AND order_id = 'o2'"
        )).scalar_one()
        assert conn.execute(text(
            "SELECT product_category_name_english FROM raw.product_category_name_translation "
            "WHERE product_category_name = 'perfumaria'"
        )).scalar_one() == "perfumery"


def test_second_load_changes_nothing(clean_db, data_dir):
    load_all(clean_db, data_dir)
    before = counts(clean_db)

    second = load_all(clean_db, data_dir)

    assert counts(clean_db) == before
    for spec in TABLES:
        r = second[spec.name]
        assert r.status == "success", r.error
        if spec.strategy == "upsert":
            assert (r.rows_inserted, r.rows_updated) == (0, 0)
            assert r.rows_unchanged == r.rows_read


def test_deleted_rows_come_back(clean_db, data_dir):
    load_all(clean_db, data_dir)
    with clean_db.begin() as conn:
        conn.execute(text("DELETE FROM raw.orders WHERE order_id IN ('o2', 'o3')"))

    r = load_table(clean_db, TABLES_BY_NAME["orders"], data_dir)

    assert (r.rows_inserted, r.rows_updated, r.rows_unchanged) == (2, 0, 1)
    assert counts(clean_db)["orders"] == 3


def test_changed_value_is_updated_once(clean_db, data_dir):
    spec = TABLES_BY_NAME["orders"]
    load_table(clean_db, spec, data_dir)
    rows = [r.copy() for r in ROWS["orders"]]
    rows[2][2] = "delivered"  # o3 got delivered since the last file
    write_csv(data_dir / spec.file, spec.columns, rows)

    r = load_table(clean_db, spec, data_dir)

    assert (r.rows_inserted, r.rows_updated, r.rows_unchanged) == (0, 1, 2)
    with clean_db.connect() as conn:
        status, run_id = conn.execute(text(
            "SELECT order_status, _run_id FROM raw.orders WHERE order_id = 'o3'"
        )).one()
    assert status == "delivered"
    assert run_id == r.run_id  # lineage: we can see which run changed it


def test_duplicate_key_in_file_fails_and_changes_nothing(clean_db, data_dir):
    spec = TABLES_BY_NAME["orders"]
    load_table(clean_db, spec, data_dir)
    write_csv(data_dir / spec.file, spec.columns, ROWS["orders"] + [ROWS["orders"][0]])

    r = load_table(clean_db, spec, data_dir)

    assert r.status == "failed"
    assert "grain" in r.error and "o1" in r.error
    assert counts(clean_db)["orders"] == 3


def test_bad_row_is_quarantined_and_good_rows_load(clean_db, data_dir, monkeypatch):
    monkeypatch.setattr(load_raw, "MAX_REJECT_RATE", 0.5)  # 1 of 3 rows bad is OK here
    spec = TABLES_BY_NAME["order_items"]
    rows = [r.copy() for r in ROWS["order_items"]]
    rows[2][5] = "-1"  # negative price
    write_csv(data_dir / spec.file, spec.columns, rows)

    r = load_table(clean_db, spec, data_dir)

    assert r.status == "success", r.error
    assert (r.rows_read, r.rows_rejected, r.rows_inserted) == (3, 1, 2)
    with clean_db.connect() as conn:
        row_number, reason, payload = conn.execute(text(
            "SELECT row_number, reason, payload FROM audit.rejected_rows WHERE run_id = :r"
        ), {"r": r.run_id}).one()
    assert row_number == 3
    assert "price" in reason and "greater_than(0)" in reason
    assert payload["price"] == "-1" and payload["order_item_id"] == "2"  # kept as it arrived


def test_circuit_breaker_stops_a_mostly_bad_file(clean_db, data_dir):
    spec = TABLES_BY_NAME["order_items"]
    load_table(clean_db, spec, data_dir)
    rows = [r.copy() for r in ROWS["order_items"]]
    rows[0][5] = "abc"
    rows[1][6] = "-3"
    write_csv(data_dir / spec.file, spec.columns, rows)

    r = load_table(clean_db, spec, data_dir)

    assert r.status == "failed" and "circuit breaker" in r.error
    assert r.rows_rejected == 2
    with clean_db.connect() as conn:
        kept = conn.execute(text("SELECT COUNT(*) FROM audit.rejected_rows")).scalar_one()
        price = conn.execute(text(
            "SELECT price FROM raw.order_items WHERE order_id = 'o1'"
        )).scalar_one()
    assert kept == 2  # bad rows are kept for debugging even though the load stopped
    assert float(price) == 29.99  # the good data already in raw is untouched


def test_database_error_rolls_back_the_whole_file(clean_db, data_dir):
    """A value pandera accepts but Postgres cannot store (too big for NUMERIC(12,2))."""
    spec = TABLES_BY_NAME["order_items"]
    rows = [r.copy() for r in ROWS["order_items"]]
    rows[2][5] = "99999999999999.00"
    write_csv(data_dir / spec.file, spec.columns, rows)

    r = load_table(clean_db, spec, data_dir)

    assert r.status == "failed" and "numeric field overflow" in r.error
    assert counts(clean_db)["order_items"] == 0  # not even the 2 good rows


def test_header_drift_is_caught_before_loading(clean_db, data_dir):
    spec = TABLES_BY_NAME["sellers"]
    renamed = ("seller_id", "zip", "seller_city", "seller_state")
    write_csv(data_dir / spec.file, renamed, ROWS["sellers"])

    r = load_table(clean_db, spec, data_dir)

    assert r.status == "failed" and "missing=['seller_zip_code_prefix']" in r.error


def test_missing_file_is_a_failed_run(clean_db, tmp_path):
    r = load_table(clean_db, TABLES_BY_NAME["orders"], tmp_path)
    assert r.status == "failed" and "make download" in r.error


def test_every_run_is_audited(clean_db, data_dir):
    load_all(clean_db, data_dir)
    (data_dir / TABLES_BY_NAME["orders"].file).unlink()
    load_table(clean_db, TABLES_BY_NAME["orders"], data_dir)

    with clean_db.connect() as conn:
        rows = conn.execute(text(
            "SELECT status, COUNT(*) FROM audit.pipeline_runs "
            "WHERE finished_at IS NOT NULL GROUP BY status"
        )).all()
    assert dict(rows) == {"success": 9, "failed": 1}


def test_table_columns_match_the_spec(clean_db):
    """sql/raw_tables.sql and ingest/tables.py must describe the same columns."""
    with clean_db.connect() as conn:
        for spec in TABLES:
            cols = conn.execute(text(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'raw' AND table_name = :t AND column_name NOT LIKE '\\_%' "
                "ORDER BY ordinal_position"
            ), {"t": spec.name}).scalars().all()
            assert tuple(cols) == spec.columns, spec.name
