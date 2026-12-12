"""Unit tests for ingest/validate.py: no database needed."""

import pandas as pd
import pytest

from ingest.tables import TABLES, TABLES_BY_NAME
from ingest.validate import RULES, split_good_bad
from tests.sample_data import ROWS


def frame(table: str, rows) -> pd.DataFrame:
    return pd.DataFrame(rows, columns=TABLES_BY_NAME[table].columns, dtype=str)


def check(table: str, rows):
    return split_good_bad(TABLES_BY_NAME[table], frame(table, rows))


def with_value(table: str, column: str, value: str):
    """The first sample row of `table`, with one column replaced."""
    row = list(ROWS[table][0])
    row[TABLES_BY_NAME[table].columns.index(column)] = value
    return row


def test_every_column_has_a_rule():
    for spec in TABLES:
        assert set(RULES[spec.name]) == set(spec.columns), spec.name


@pytest.mark.parametrize("table", [t.name for t in TABLES])
def test_sample_rows_are_all_good(table):
    good, bad = check(table, ROWS[table])
    assert bad == {}
    assert len(good) == len(ROWS[table])


@pytest.mark.parametrize(
    ("table", "column", "value", "expected"),
    [
        ("order_items", "price", "0", "greater_than(0)"),
        ("order_items", "price", "-5", "greater_than(0)"),
        ("order_items", "price", "abc", "coerce_dtype"),
        ("order_items", "order_item_id", "0", "greater_than_or_equal_to(1)"),
        ("order_items", "product_id", "", "not_nullable"),
        ("orders", "order_status", "lost", "isin"),
        ("orders", "order_purchase_timestamp", "", "not_nullable"),
        ("orders", "order_approved_at", "2017-13-45 99:00:00", "coerce_dtype"),
        ("order_reviews", "review_score", "6", "in_range(1, 5)"),
        ("order_payments", "payment_installments", "-1", "greater_than_or_equal_to(0)"),
        ("order_payments", "payment_type", "bitcoin", "isin"),
        ("customers", "customer_state", "sp", "state must be 2 capital letters"),
        ("customers", "customer_zip_code_prefix", "ABCDE", "zip prefix"),
        ("geolocation", "geolocation_lat", "123.4", "in_range(-90, 90)"),
    ],
)
def test_bad_value_is_rejected_with_a_reason(table, column, value, expected):
    rows = ROWS[table][:1] + [with_value(table, column, value)]
    good, bad = check(table, rows)

    assert list(good) == [0]  # the good row still passes
    assert list(bad) == [1]
    assert column in bad[1] and expected in bad[1]


def test_zero_installments_and_zero_payment_are_allowed():
    """They look wrong but really exist in Olist (vouchers), so they must not be rejected."""
    row = with_value("order_payments", "payment_installments", "0")
    row[4] = "0.00"
    _, bad = check("order_payments", [row])
    assert bad == {}


def test_one_row_can_have_several_reasons():
    row = with_value("order_items", "price", "-1")
    row[6] = "-2"  # freight_value
    _, bad = check("order_items", [row])
    assert "price" in bad[0] and "freight_value" in bad[0]


def test_input_frame_is_not_changed():
    df = frame("orders", ROWS["orders"])
    before = df.copy()
    split_good_bad(TABLES_BY_NAME["orders"], df)
    pd.testing.assert_frame_equal(df, before)  # good rows are loaded exactly as they arrived
