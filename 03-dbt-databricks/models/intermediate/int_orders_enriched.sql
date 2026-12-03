{{ config(materialized='view') }}

-- int_orders_enriched: every order, joined to what it needs for reporting.
--
-- LEFT JOINs on purpose: an order whose product or customer is missing
-- from staging is still an order — it stays here with NULLs, and the
-- fact model filters it out. Dropping it here would hide bad data.
-- The category_group comes from the product_categories seed, so the
-- reporting aggregates can group by a business-friendly family instead
-- of the raw category name.

with orders as (
    select * from {{ ref('stg_orders') }}
),

products as (
    select * from {{ ref('stg_products') }}
),

customers as (
    select * from {{ ref('stg_customers') }}
),

categories as (
    select * from {{ ref('product_categories') }}
)

select
    o.order_id,
    o.customer_id,
    o.product_id,
    o.order_date,
    year(o.order_date) as order_year,
    month(o.order_date) as order_month,
    o.quantity,
    o.unit_price,
    o.total_amount,
    -- Recomputed total: the fact and the tests compare this with
    -- total_amount to catch source rows that do not reconcile.
    round(o.quantity * o.unit_price, 2) as computed_total,
    p.product_name,
    p.category,
    c.category_group,
    cu.country as customer_country,
    cu.email as customer_email
from orders o
left join products p
    on o.product_id = p.product_id
left join customers cu
    on o.customer_id = cu.customer_id
left join categories c
    on p.category = c.category
