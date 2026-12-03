{{ config(materialized='view') }}

-- stg_orders: one clean row per order.
-- Bronze can hold the same order_id twice (a re-delivered file), so we
-- keep only the most recently ingested row per order_id.
-- Validation does NOT happen here: orders with unknown products or
-- customers, bad totals, or non-positive amounts are kept, and the
-- intermediate model + tests flag them. Staging stays a faithful copy
-- of the source; business rules live downstream.

with source as (
    select * from {{ source('lakehouse', 'bronze_orders') }}
),

deduped as (
    select
        order_id,
        customer_id,
        product_id,
        order_date,
        quantity,
        unit_price,
        total_amount,
        row_number() over (
            partition by order_id
            order by _ingest_timestamp desc
        ) as _rn
    from source
)

select
    order_id,
    customer_id,
    product_id,
    order_date,
    quantity,
    unit_price,
    total_amount
from deduped
where _rn = 1
