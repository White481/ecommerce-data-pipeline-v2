"""Which CSV goes into which raw table, and what the grain (unique key) is.

The column lists must match sql/raw_tables.sql (a test checks this), and they
must match the CSV header exactly: if Olist renames a column, the load stops
before touching the database instead of loading the wrong data.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class TableSpec:
    name: str                # table in the raw schema
    file: str                # CSV file name inside data/olist/
    columns: tuple[str, ...]  # CSV header, in order
    key: tuple[str, ...]     # the grain; empty = no key, so full refresh

    @property
    def strategy(self) -> str:
        return "upsert" if self.key else "full_refresh"


TABLES: tuple[TableSpec, ...] = (
    TableSpec(
        name="orders",
        file="olist_orders_dataset.csv",
        columns=(
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
        ),
        key=("order_id",),
    ),
    TableSpec(
        name="order_items",
        file="olist_order_items_dataset.csv",
        columns=(
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "shipping_limit_date",
            "price",
            "freight_value",
        ),
        key=("order_id", "order_item_id"),
    ),
    TableSpec(
        name="order_payments",
        file="olist_order_payments_dataset.csv",
        columns=(
            "order_id",
            "payment_sequential",
            "payment_type",
            "payment_installments",
            "payment_value",
        ),
        key=("order_id", "payment_sequential"),
    ),
    TableSpec(
        name="order_reviews",
        file="olist_order_reviews_dataset.csv",
        columns=(
            "review_id",
            "order_id",
            "review_score",
            "review_comment_title",
            "review_comment_message",
            "review_creation_date",
            "review_answer_timestamp",
        ),
        key=("review_id", "order_id"),
    ),
    TableSpec(
        name="customers",
        file="olist_customers_dataset.csv",
        columns=(
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state",
        ),
        key=("customer_id",),
    ),
    TableSpec(
        name="sellers",
        file="olist_sellers_dataset.csv",
        columns=("seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"),
        key=("seller_id",),
    ),
    TableSpec(
        name="products",
        file="olist_products_dataset.csv",
        columns=(
            "product_id",
            "product_category_name",
            "product_name_lenght",
            "product_description_lenght",
            "product_photos_qty",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
        ),
        key=("product_id",),
    ),
    TableSpec(
        name="product_category_name_translation",
        file="product_category_name_translation.csv",
        columns=("product_category_name", "product_category_name_english"),
        key=("product_category_name",),
    ),
    TableSpec(
        name="geolocation",
        file="olist_geolocation_dataset.csv",
        columns=(
            "geolocation_zip_code_prefix",
            "geolocation_lat",
            "geolocation_lng",
            "geolocation_city",
            "geolocation_state",
        ),
        key=(),  # no natural key: full refresh
    ),
)

TABLES_BY_NAME = {t.name: t for t in TABLES}
