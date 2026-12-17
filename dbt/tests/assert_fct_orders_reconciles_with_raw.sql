-- Totals in the fact table must equal the raw tables exactly.
-- Catches double counting and lost rows. Returns a row only on a mismatch.
with fct as (
    select count(*) as orders, sum(items_value) as items, sum(freight_value) as freight, sum(paid) as paid
    from {{ ref('fct_orders') }}
),

raw_totals as (
    select
        (select count(*) from {{ source('raw', 'orders') }})                as orders,
        (select sum(price) from {{ source('raw', 'order_items') }})         as items,
        (select sum(freight_value) from {{ source('raw', 'order_items') }}) as freight,
        (select sum(payment_value) from {{ source('raw', 'order_payments') }}) as paid
)

select fct.*, r.orders as raw_orders, r.items as raw_items, r.freight as raw_freight, r.paid as raw_paid
from fct cross join raw_totals as r
where (fct.orders, fct.items, fct.freight, fct.paid)
      is distinct from (r.orders, r.items, r.freight, r.paid)
