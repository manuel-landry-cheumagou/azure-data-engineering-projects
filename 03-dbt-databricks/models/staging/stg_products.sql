{{ config(materialized='view') }}

-- stg_products: one clean row per product.
-- Bronze can hold the same product_id twice (a re-delivered file, or a
-- second batch that re-lists a product), so we keep only the most
-- recently ingested row per product_id.

with source as (
    select * from {{ source('lakehouse', 'bronze_products') }}
),

deduped as (
    select
        product_id,
        product_name,
        category,
        unit_price,
        row_number() over (
            partition by product_id
            order by _ingest_timestamp desc
        ) as _rn
    from source
)

select
    product_id,
    product_name,
    category,
    unit_price
from deduped
where _rn = 1
