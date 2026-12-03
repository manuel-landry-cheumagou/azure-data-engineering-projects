{{ config(materialized='table') }}

-- dim_product: the product dimension (SCD Type 1 — latest wins).
-- product_key is a stable surrogate key from the macro, so reporting
-- never depends on the source's business key. category_group comes
-- from the product_categories seed, so reports can group by family.

select
    {{ surrogate_key(['p.product_id']) }} as product_key,
    p.product_id,
    p.product_name,
    p.category,
    c.category_group,
    p.unit_price,
    current_timestamp() as _dbt_loaded_at
from {{ ref('stg_products') }} p
left join {{ ref('product_categories') }} c
    on p.category = c.category
