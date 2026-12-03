{% snapshot snap_products %}

{{
    config(
      target_schema='snapshots',
      unique_key='product_id',
      strategy='check',
      check_cols=['product_name', 'category', 'unit_price'],
    )
}}

-- snap_products: SCD Type 2 history of the product dimension.
--
-- Strategy is "check" (not "timestamp") on purpose: the staging
-- products have no updated_at column, so dbt watches the three
-- business columns instead. Any change to a product's name, category,
-- or price closes the old row (dbt_valid_to) and opens a new one.
--
-- Run it with `dbt snapshot`. The result table has dbt's standard
-- SCD columns: dbt_scd_id, dbt_updated_at, dbt_valid_from,
-- dbt_valid_to. Current rows are the ones with dbt_valid_to IS NULL.
--
-- Try it: change a unit_price in the source CSVs, re-run Project 02
-- notebook 01 + 02, then `dbt run` and `dbt snapshot` here — the
-- snapshot keeps both the old and the new price, with dates.

select
    product_id,
    product_name,
    category,
    unit_price
from {{ ref('stg_products') }}

{% endsnapshot %}
