{{ config(materialized='view') }}

-- stg_customers: one clean row per customer.
-- Same dedupe pattern as stg_products, plus one real cleaning step:
-- emails are lower-cased and trimmed, because "John@Example.com" and
-- "john@example.com " are the same person.

with source as (
    select * from {{ source('lakehouse', 'bronze_customers') }}
),

deduped as (
    select
        customer_id,
        first_name,
        last_name,
        lower(trim(email)) as email,
        country,
        signup_date,
        row_number() over (
            partition by customer_id
            order by _ingest_timestamp desc
        ) as _rn
    from source
)

select
    customer_id,
    first_name,
    last_name,
    email,
    country,
    signup_date
from deduped
where _rn = 1
