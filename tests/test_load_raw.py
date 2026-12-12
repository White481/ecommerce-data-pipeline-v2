"""Unit tests for the pure helpers in ingest/load_raw.py (no database needed)."""

import pytest

from ingest.load_raw import (
    LoadError,
    build_duplicate_check_sql,
    build_upsert_sql,
    check_header,
    read_header,
)
from ingest.tables import TABLES, TABLES_BY_NAME


def test_every_table_has_a_unique_name_and_file():
    assert len({t.name for t in TABLES}) == 9
    assert len({t.file for t in TABLES}) == 9


def test_key_columns_are_real_columns():
    for spec in TABLES:
        assert set(spec.key) <= set(spec.columns), spec.name


def test_only_geolocation_is_full_refresh():
    full = [t.name for t in TABLES if t.strategy == "full_refresh"]
    assert full == ["geolocation"]


def test_read_header_strips_bom(tmp_path):
    f = tmp_path / "x.csv"
    f.write_bytes("﻿product_category_name,product_category_name_english\na,b\n".encode())
    assert read_header(f) == ["product_category_name", "product_category_name_english"]


def test_check_header_accepts_exact_match():
    spec = TABLES_BY_NAME["sellers"]
    check_header(spec, list(spec.columns))  # no error


def test_check_header_names_the_missing_and_extra_columns():
    spec = TABLES_BY_NAME["sellers"]
    header = ["seller_id", "seller_zip", "seller_city", "seller_state"]
    with pytest.raises(LoadError, match=r"missing=\['seller_zip_code_prefix'\].*extra=\['seller_zip'\]"):
        check_header(spec, header)


def test_check_header_rejects_reordered_columns():
    spec = TABLES_BY_NAME["sellers"]
    with pytest.raises(LoadError, match="order changed"):
        check_header(spec, list(reversed(spec.columns)))


def test_upsert_sql_updates_only_non_key_columns_and_only_on_change():
    sql = build_upsert_sql(TABLES_BY_NAME["order_items"], "_stage")
    assert "ON CONFLICT (order_id, order_item_id)" in sql
    assert "price = EXCLUDED.price" in sql
    assert "order_id = EXCLUDED.order_id" not in sql  # never rewrite the key
    assert "IS DISTINCT FROM" in sql  # unchanged rows are left alone
    assert "RETURNING (xmax = 0)" in sql


def test_duplicate_check_groups_by_the_key():
    sql = build_duplicate_check_sql(TABLES_BY_NAME["order_reviews"], "_stage")
    assert "GROUP BY review_id, order_id" in sql
