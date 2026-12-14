-- A delivered order must have a delivery date.
-- Olist has 8 known orders that break this (source data is incomplete), so warn
-- instead of failing, but fail if it grows past 20: that means something changed.
{{ config(severity='error', warn_if='>0', error_if='>20') }}

select order_id, status, delivered_at
from {{ ref('stg_orders') }}
where status = 'delivered'
  and delivered_at is null
