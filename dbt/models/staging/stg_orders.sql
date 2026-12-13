-- One row per order. Rename columns to short, consistent names.
select
    order_id,
    customer_id,
    order_status                                 as status,
    order_purchase_timestamp                     as purchased_at,
    order_approved_at                            as approved_at,
    order_delivered_carrier_date                 as shipped_at,
    order_delivered_customer_date                as delivered_at,
    order_estimated_delivery_date::date          as estimated_delivery_date,

    -- handy flags for the marts
    order_status = 'delivered'                         as is_delivered,      -- (1)
    order_delivered_customer_date > order_estimated_delivery_date
                                                 as is_late            -- (2)
from {{ source('raw', 'orders') }}                                      -- (3)