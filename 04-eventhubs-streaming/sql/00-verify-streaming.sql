-- 00-verify-streaming.sql — Bronze stream checks (Project 04)
--
-- Run these in a SQL notebook (or %sql cells) against the
-- retail_streaming database while notebook 01 is running, or after
-- stopping it. Expected results are written next to each query.
--
-- NOTE: the streaming queries write continuously, so counts grow
-- between runs — that is the point. Compare orders of magnitude, not
-- exact numbers, unless the producer has finished and all queries
-- have caught up.

-- 1. Bronze row count. Expected: the number of events the producer
--    has sent so far (plus any replayed from a fresh checkpoint).
SELECT COUNT(*) AS bronze_rows FROM retail_streaming.bronze_orders_stream;

-- 2. Latest event received. Expected: within seconds/minutes of now
--    while the producer is running. If it is hours old, the stream is
--    stuck or the producer stopped — check the Streaming tab in the
--    notebook and the producer's output.
SELECT MAX(_event_enqueued_time) AS latest_event_received
FROM retail_streaming.bronze_orders_stream;

-- 3. Streaming lag: seconds between the newest event in Bronze and
--    now. Expected: under a few minutes while the producer runs.
--    (current_timestamp() is the cluster's clock; small skew is normal.)
SELECT
  ROUND(UNIX_TIMESTAMP(CURRENT_TIMESTAMP())
      - UNIX_TIMESTAMP(MAX(_event_enqueued_time))) AS lag_seconds
FROM retail_streaming.bronze_orders_stream;

-- 4. Events per minute — the shape of the stream. Expected: roughly
--    the producer's --rate (default 5/s = ~300/min) while it runs.
SELECT
  DATE_TRUNC('minute', _event_enqueued_time) AS minute,
  COUNT(*) AS events
FROM retail_streaming.bronze_orders_stream
GROUP BY DATE_TRUNC('minute', _event_enqueued_time)
ORDER BY minute DESC
LIMIT 10;

-- 5. No duplicate event_ids in Bronze. Expected: 0. (Dedupe happens
--    in Silver, but the producer makes unique event_ids — a count here
--    means the producer was run twice with the same seed.)
SELECT COUNT(*) AS duplicate_event_ids
FROM (
  SELECT _event_id, COUNT(*) AS n
  FROM retail_streaming.bronze_orders_stream
  GROUP BY _event_id
  HAVING COUNT(*) > 1
);

-- 6. Sample of the newest events. Expected: one row per order, with
--    product_name, category, and a total_amount that equals
--    quantity * unit_price.
SELECT order_id, customer_id, product_id, product_name, category,
       quantity, unit_price, total_amount, order_timestamp,
       _partition, _offset
FROM retail_streaming.bronze_orders_stream
ORDER BY _event_enqueued_time DESC
LIMIT 5;
