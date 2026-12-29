INSERT INTO sink_metrics_5m
SELECT window_start, window_end, window_size_seconds, product_id, order_count, order_amount_cents,
  review_count, negative_review_count, avg_rating, negative_review_pct
FROM metrics_5m
