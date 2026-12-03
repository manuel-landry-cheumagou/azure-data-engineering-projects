{{ config(
    materialized='incremental',
    unique_key='order_id',
    incremental_strategy='merge'
) }}

-- fact_sales: one row per valid order. INCREMENTAL, merged on order_id.
--
-- Only orders whose product and customer both resolved make it in —
-- the rest stay visible in int_orders_enriched (NULL product_name /
-- customer_email) instead of silently vanishing.
--
-- Incremental runs only pick up orders the fact does not already have
-- (append-only fact; orders never change after they are written). The
-- merge on order_id is the safety net: re-running a full refresh
-- rebuilds the same table.

select
    order_id,
    customer_id,
    product_id,
    order_date,
    quantity,
    unit_price,
    total_amount
from {{ ref('int_orders_enriched') }}
where product_name is not null
  and customer_email is not null

{% if is_incremental() %}
  -- Append-only: only orders the fact does not already have.
  and order_id not in (select order_id from {{ this }})
{% endif %}
