-- One row per seller.
select seller_id, zip_prefix, city, state
from {{ ref('stg_sellers') }}
