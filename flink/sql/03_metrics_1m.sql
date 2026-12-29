-- One row per product and minute, sent when the minute closes. Orders and reviews are counted
-- side by side in one pass, so a product with only one of them still gets a row.
CREATE TEMPORARY VIEW metrics_1m AS
SELECT
  window_start,
  window_end,
  60 AS window_size_seconds,
  product_id,
  COUNT(*) FILTER (WHERE kind = 'order') AS order_count,
  COALESCE(SUM(amount_cents) FILTER (WHERE kind = 'order'), 0) AS order_amount_cents,
  COUNT(*) FILTER (WHERE kind = 'review') AS review_count,
  COUNT(*) FILTER (WHERE kind = 'review' AND rating <= 2) AS negative_review_count,
  -- Without the decimal types Flink would divide whole numbers and drop the fraction.
  AVG(CAST(rating AS DECIMAL(10, 0))) FILTER (WHERE kind = 'review') AS avg_rating,
  100.0 * COUNT(*) FILTER (WHERE kind = 'review' AND rating <= 2)
    / NULLIF(COUNT(*) FILTER (WHERE kind = 'review'), 0) AS negative_review_pct
FROM TABLE(TUMBLE(TABLE unique_events, DESCRIPTOR(event_time), INTERVAL '1' MINUTE))
GROUP BY window_start, window_end, product_id
