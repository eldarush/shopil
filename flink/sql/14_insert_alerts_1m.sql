INSERT INTO sink_alerts_1m
SELECT window_start, window_end, window_size_seconds, product_id, order_count, order_amount_cents,
  review_count, negative_review_count, avg_rating, negative_review_pct,
  'negative_reviews' AS alert_type, 3 AS negative_review_threshold
FROM metrics_1m
WHERE negative_review_count >= 3
