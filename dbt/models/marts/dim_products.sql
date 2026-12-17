-- One row per product, with the category in English.
-- Fall back to the Portuguese name if there is no translation, then 'unknown'.
select
    p.product_id,
    coalesce(t.category_en, p.category_pt, 'unknown')  as category,
    p.photos,
    p.weight_g,
    p.length_cm,
    p.height_cm,
    p.width_cm
from {{ ref('stg_products') }} as p
left join {{ ref('stg_product_categories') }} as t on t.category_pt = p.category_pt
