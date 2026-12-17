-- One row per item line in an order (grain: order_id + item_seq).
select
    order_id,
    order_item_id        as item_seq,
    product_id,
    seller_id,
    shipping_limit_date  as ship_by,
    price,
    freight_value        as freight
from {{ source('raw', 'order_items') }}
