INSERT INTO sink_top2_1m
SELECT window_start, window_end, window_size_seconds, product_id, order_count, order_amount_cents,
  review_count, negative_review_count, avg_rating, negative_review_pct, `rank`
FROM (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY window_start, window_end ORDER BY order_amount_cents DESC, product_id ASC) AS `rank`
  FROM metrics_1m
  WHERE order_count > 0
)
WHERE `rank` <= 2
