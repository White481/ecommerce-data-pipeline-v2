-- One row per payment of an order (grain: order_id + payment_seq).
-- An order can have several payments (e.g. 3 vouchers): sum them per order
-- BEFORE joining to orders, or revenue is counted more than once.
select
    order_id,
    payment_sequential    as payment_seq,
    payment_type,
    payment_installments  as installments,
    payment_value         as amount
from {{ source('raw', 'order_payments') }}
