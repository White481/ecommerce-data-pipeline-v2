-- One row per real person (customer_unique_id), not per customer_id.
-- People move: keep the address from their most recent order.
select distinct on (c.customer_unique_id)
    c.customer_unique_id,
    c.zip_prefix,
    c.city,
    c.state
from {{ ref('stg_customers') }} as c
left join {{ ref('stg_orders') }} as o on o.customer_id = c.customer_id
order by c.customer_unique_id, o.purchased_at desc nulls last, c.customer_id
