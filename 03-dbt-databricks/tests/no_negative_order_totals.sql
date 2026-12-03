-- no_negative_order_totals: a singular (custom) test.
-- A test passes when its query returns ZERO rows.
-- Any order in the fact with a negative total is a data bug, so this
-- test must return nothing. Run it with `dbt test`.

select
    order_id,
    total_amount
from {{ ref('fact_sales') }}
where total_amount < 0
