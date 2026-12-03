{{ config(materialized='table') }}

-- top_products: the 10 products by revenue.
-- Same numbers as Project 02's gold_top_products, rebuilt as a
-- versioned dbt model — run the verification query in the README to
-- compare the two.

select
    p.product_id,
    p.product_name,
    p.category,
    p.category_group,
    count(*) as order_count,
    sum(f.quantity) as units_sold,
    round(sum(f.total_amount), 2) as revenue
from {{ ref('fact_sales') }} f
join {{ ref('dim_product') }} p
    on f.product_id = p.product_id
group by
    p.product_id,
    p.product_name,
    p.category,
    p.category_group
order by revenue desc
limit 10
