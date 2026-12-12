"""Data quality rules for each Olist file, written with pandera.

The idea (quarantine pattern): a few bad rows should not stop the whole load,
and they should not slip into the warehouse either. So every file is split into
  good rows -> loaded into raw.<table>
  bad rows  -> written to audit.rejected_rows with the reason, for someone to look at

Validation runs in two passes, because pandera cannot check `price > 0` on a
value it could not even turn into a number:
  1. types:  can each value be parsed as its type? ("abc" is not a price)
  2. rules:  on the parsed values: not null, ranges, allowed values ...

A duplicate KEY is not handled here on purpose. That means our grain is wrong,
which is a design problem, not a bad row, so load_raw.py stops the whole file.
"""

from dataclasses import dataclass

import pandas as pd
import pandera.pandas as pa
from pandera.pandas import Check, Column, DataFrameSchema

from ingest.tables import TableSpec


@dataclass(frozen=True)
class Rule:
    dtype: str                       # pandas dtype to parse into
    nullable: bool = True
    checks: tuple[Check, ...] = ()


TEXT = "string"
INT = "Int64"          # capital I: pandas' integer type that allows missing values
FLOAT = "Float64"
TS = "datetime64[ns]"

STATE = Check.str_matches(r"^[A-Z]{2}$", error="state must be 2 capital letters, e.g. SP")
ZIP = Check.str_matches(r"^\d{4,5}$", error="zip prefix must be 4-5 digits")
NOT_NEGATIVE = Check.ge(0)

ORDER_STATUSES = [
    "created", "approved", "invoiced", "processing", "shipped",
    "delivered", "canceled", "unavailable",
]
PAYMENT_TYPES = ["credit_card", "boleto", "voucher", "debit_card", "not_defined"]

RULES: dict[str, dict[str, Rule]] = {
    "orders": {
        "order_id": Rule(TEXT, nullable=False),
        "customer_id": Rule(TEXT, nullable=False),
        "order_status": Rule(TEXT, nullable=False, checks=(Check.isin(ORDER_STATUSES),)),
        "order_purchase_timestamp": Rule(TS, nullable=False),
        "order_approved_at": Rule(TS),
        "order_delivered_carrier_date": Rule(TS),
        "order_delivered_customer_date": Rule(TS),
        "order_estimated_delivery_date": Rule(TS),
    },
    "order_items": {
        "order_id": Rule(TEXT, nullable=False),
        "order_item_id": Rule(INT, nullable=False, checks=(Check.ge(1),)),
        "product_id": Rule(TEXT, nullable=False),
        "seller_id": Rule(TEXT, nullable=False),
        "shipping_limit_date": Rule(TS),
        "price": Rule(FLOAT, nullable=False, checks=(Check.gt(0),)),
        "freight_value": Rule(FLOAT, nullable=False, checks=(NOT_NEGATIVE,)),
    },
    "order_payments": {
        "order_id": Rule(TEXT, nullable=False),
        "payment_sequential": Rule(INT, nullable=False, checks=(Check.ge(1),)),
        "payment_type": Rule(TEXT, checks=(Check.isin(PAYMENT_TYPES),)),
        # 0 installments and 0.00 vouchers really exist in Olist, so >= 0, not > 0
        "payment_installments": Rule(INT, checks=(NOT_NEGATIVE,)),
        "payment_value": Rule(FLOAT, checks=(NOT_NEGATIVE,)),
    },
    "order_reviews": {
        "review_id": Rule(TEXT, nullable=False),
        "order_id": Rule(TEXT, nullable=False),
        "review_score": Rule(INT, nullable=False, checks=(Check.in_range(1, 5),)),
        "review_comment_title": Rule(TEXT),
        "review_comment_message": Rule(TEXT),
        "review_creation_date": Rule(TS),
        "review_answer_timestamp": Rule(TS),
    },
    "customers": {
        "customer_id": Rule(TEXT, nullable=False),
        "customer_unique_id": Rule(TEXT, nullable=False),
        "customer_zip_code_prefix": Rule(TEXT, checks=(ZIP,)),
        "customer_city": Rule(TEXT),
        "customer_state": Rule(TEXT, checks=(STATE,)),
    },
    "sellers": {
        "seller_id": Rule(TEXT, nullable=False),
        "seller_zip_code_prefix": Rule(TEXT, checks=(ZIP,)),
        "seller_city": Rule(TEXT),
        "seller_state": Rule(TEXT, checks=(STATE,)),
    },
    "products": {
        "product_id": Rule(TEXT, nullable=False),
        "product_category_name": Rule(TEXT),
        "product_name_lenght": Rule(INT, checks=(NOT_NEGATIVE,)),
        "product_description_lenght": Rule(INT, checks=(NOT_NEGATIVE,)),
        "product_photos_qty": Rule(INT, checks=(NOT_NEGATIVE,)),
        "product_weight_g": Rule(INT, checks=(NOT_NEGATIVE,)),
        "product_length_cm": Rule(INT, checks=(NOT_NEGATIVE,)),
        "product_height_cm": Rule(INT, checks=(NOT_NEGATIVE,)),
        "product_width_cm": Rule(INT, checks=(NOT_NEGATIVE,)),
    },
    "product_category_name_translation": {
        "product_category_name": Rule(TEXT, nullable=False),
        "product_category_name_english": Rule(TEXT, nullable=False),
    },
    "geolocation": {
        "geolocation_zip_code_prefix": Rule(TEXT, nullable=False, checks=(ZIP,)),
        "geolocation_lat": Rule(FLOAT, nullable=False, checks=(Check.in_range(-90, 90),)),
        "geolocation_lng": Rule(FLOAT, nullable=False, checks=(Check.in_range(-180, 180),)),
        "geolocation_city": Rule(TEXT),
        "geolocation_state": Rule(TEXT, checks=(STATE,)),
    },
}


def type_schema(spec: TableSpec) -> DataFrameSchema:
    """Pass 1: only 'can this be parsed?'. coerce=True converts the text to the dtype."""
    rules = RULES[spec.name]
    return DataFrameSchema(
        {c: Column(rules[c].dtype, nullable=True) for c in spec.columns},
        coerce=True,
        strict=True,
    )


def rule_schema(spec: TableSpec) -> DataFrameSchema:
    """Pass 2: the business rules, on values that are already parsed."""
    rules = RULES[spec.name]
    return DataFrameSchema(
        {
            c: Column(rules[c].dtype, nullable=rules[c].nullable, checks=list(rules[c].checks))
            for c in spec.columns
        },
        strict=True,
    )


def _reasons(err: pa.errors.SchemaErrors) -> dict[int, list[str]]:
    """Turn pandera's failure table into {row index: ["column: what failed (value)", ...]}."""
    cases = err.failure_cases
    if cases["index"].isna().any():
        # A failure that is about the whole column, not one row: we cannot
        # quarantine our way out of it, so stop the file.
        whole = cases[cases["index"].isna()].iloc[0]
        raise ValueError(f"column-level check failed: {whole['column']}: {whole['check']}")
    out: dict[int, list[str]] = {}
    for case in cases.itertuples():
        if str(case.check).startswith("dtype("):
            continue  # pandera repeats every coerce failure as a dtype failure
        out.setdefault(int(case.index), []).append(
            f"{case.column}: {case.check} (value={case.failure_case!r})"
        )
    return out


def split_good_bad(spec: TableSpec, df: pd.DataFrame) -> tuple[pd.Index, dict[int, str]]:
    """Validate the raw text DataFrame of one file.

    Returns the index of good rows, and {index: reason} for bad rows.
    `df` is not changed: the GOOD rows are loaded exactly as they arrived.
    """
    candidate = df.replace("", pd.NA)  # empty CSV field = missing value
    bad: dict[int, list[str]] = {}

    try:
        typed = type_schema(spec).validate(candidate, lazy=True)
    except pa.errors.SchemaErrors as err:
        bad.update(_reasons(err))
        typed = type_schema(spec).validate(candidate.drop(index=list(bad)))

    try:
        rule_schema(spec).validate(typed, lazy=True)
    except pa.errors.SchemaErrors as err:
        for idx, reasons in _reasons(err).items():
            bad.setdefault(idx, []).extend(reasons)

    good = df.index.difference(list(bad))
    return good, {i: "; ".join(r) for i, r in sorted(bad.items())}

