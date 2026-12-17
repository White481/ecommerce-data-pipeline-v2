-- One row per order: what was bought and what was paid.
-- Items and payments are summed per order FIRST, then joined,
-- so an order with 3 payments is still one row (no double counting).
with items as (
    select
        order_id,
        count(*)      as item_count,
        sum(price)    as items_value,
        sum(freight)  as freight_value
    from {{ ref('stg_order_items') }}
    group by order_id
),

payments as (
    select
        order_id,
        sum(amount)  as paid,
        count(*)     as payment_count
    from {{ ref('stg_order_payments') }}
    group by order_id
)

select
    o.order_id,
    c.customer_unique_id,
    o.status,
    o.purchased_at,
    o.purchased_at::date          as order_date,
    o.delivered_at,
    o.is_delivered,
    o.is_late,
    -- no item rows means nothing was sold: 0 is a fact
    coalesce(i.item_count, 0)     as item_count,
    coalesce(i.items_value, 0)    as items_value,
    coalesce(i.freight_value, 0)  as freight_value,
    -- no payment rows means we do not know what was paid: keep NULL, not 0
    p.paid,
    coalesce(p.payment_count, 0)  as payment_count
from {{ ref('stg_orders') }} as o
left join items as i on i.order_id = o.order_id
left join payments as p on p.order_id = o.order_id
left join {{ ref('stg_customers') }} as c on c.customer_id = o.customer_id
