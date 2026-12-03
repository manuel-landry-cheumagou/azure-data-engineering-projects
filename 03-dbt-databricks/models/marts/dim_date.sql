{{ config(materialized='table') }}

-- dim_date: a calendar covering every order date in the data.
-- Same pattern as Project 02 notebook 03: a bounds CTE over the
-- staging orders, then sequence() + explode() to one row per day.
-- Rebuilt (full table) on every run, so the calendar always covers
-- the data. Spark's dayofweek() returns 1 = Sunday … 7 = Saturday.

with bounds as (
    select
        min(order_date) as min_date,
        max(order_date) as max_date
    from {{ ref('stg_orders') }}
)

select
    d as date_key,
    year(d) as year,
    month(d) as month,
    date_format(d, 'MMMM') as month_name,
    quarter(d) as quarter,
    dayofweek(d) as day_of_week,
    date_format(d, 'EEEE') as day_name,
    case when dayofweek(d) in (1, 7) then true else false end as is_weekend
from bounds
lateral view explode(sequence(min_date, max_date)) t as d
