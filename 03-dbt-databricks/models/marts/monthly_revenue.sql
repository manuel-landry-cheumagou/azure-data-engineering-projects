{{ config(materialized='table') }}

-- monthly_revenue: revenue by month and category family.
-- Same numbers as Project 02's gold_monthly_revenue, rebuilt as a
-- versioned dbt model — run the verification query in the README to
-- compare the two.

select
    year(f.order_date) as year,
    month(f.order_date) as month,
    date_format(f.order_date, 'MMMM') as month_name,
    p.category_group as category_group,
    count(*) as order_count,
    sum(f.quantity) as units_sold,
    round(sum(f.total_amount), 2) as revenue,
    round(avg(f.total_amount), 2) as avg_order_value
from {{ ref('fact_sales') }} f
join {{ ref('dim_product') }} p
    on f.product_id = p.product_id
group by
    year(f.order_date),
    month(f.order_date),
    date_format(f.order_date, 'MMMM'),
    p.category_group
