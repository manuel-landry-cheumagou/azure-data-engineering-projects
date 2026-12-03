-- 02-verify-gold-stream.sql — Gold stream checks (Project 04)
--
-- Run these against the retail_streaming database while notebook 03
-- is running, or after stopping it.
--
-- NOTE: revenue per minute only shows a window AFTER the watermark
-- passes it (about 10 minutes after the window ends, with the default
-- watermark). A just-arrived event does not appear in the minute
-- table immediately — gold_top_products is the table to watch for
-- live movement.

-- 1. Gold revenue vs Silver revenue. Expected: equal, once all
--    windows have closed (watermark passed). While the stream is
--    live, gold_top_products is the table that matches Silver exactly
--    — it updates every micro-batch.
SELECT
  (SELECT COALESCE(SUM(total_amount), 0)
     FROM retail_streaming.orders_clean_stream) AS silver_revenue,
  (SELECT COALESCE(SUM(revenue), 0)
     FROM retail_streaming.gold_top_products) AS gold_top_products_revenue;

-- 2. Top 10 products by revenue. Expected: the same products as the
--    batch top-products in Project 02, with running totals.
SELECT product_id, product_name, category, revenue, orders
FROM retail_streaming.gold_top_products
ORDER BY revenue DESC
LIMIT 10;

-- 3. One row per product in gold_top_products. Expected: at most 50
--    rows (the catalog size) — the MERGE keeps one row per product.
SELECT COUNT(*) AS products_in_gold
FROM retail_streaming.gold_top_products;

-- 4. Closed 1-minute windows. Expected: grows over time; each row is
--    one minute of orders, with revenue and order count.
SELECT COUNT(*) AS closed_minute_windows
FROM retail_streaming.gold_revenue_per_minute;

-- 5. Latest closed minute window. Expected: a window ending roughly
--    10 minutes ago (watermark delay), with revenue matching the
--    orders in that minute.
SELECT window_start, window_end, revenue, orders
FROM retail_streaming.gold_revenue_per_minute
ORDER BY window_start DESC
LIMIT 5;

-- 6. Revenue per minute sums to Silver revenue (once windows close).
--    Expected: the two numbers match, apart from the last ~10 minutes
--    of open windows still waiting on the watermark.
SELECT
  (SELECT COALESCE(SUM(revenue), 0)
     FROM retail_streaming.gold_revenue_per_minute) AS minute_windows_revenue,
  (SELECT COALESCE(SUM(total_amount), 0)
     FROM retail_streaming.orders_clean_stream) AS silver_revenue;

-- 7. Hourly windows. Expected: one row per hour with orders, revenue
--    matching the minute windows inside that hour.
SELECT window_start, window_end, revenue, orders
FROM retail_streaming.gold_revenue_per_hour
ORDER BY window_start DESC
LIMIT 5;
