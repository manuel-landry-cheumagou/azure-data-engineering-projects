{{ config(materialized='table') }}

-- dim_customer: the customer dimension (SCD Type 1 — latest wins).

select
    {{ surrogate_key(['customer_id']) }} as customer_key,
    customer_id,
    first_name,
    last_name,
    email,
    country,
    signup_date,
    current_timestamp() as _dbt_loaded_at
from {{ ref('stg_customers') }}
