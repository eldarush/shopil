-- Test sink with the column order of the shared interface.
CREATE TEMPORARY TABLE sink_metrics_1m (
  window_start TIMESTAMP(3),
  window_end TIMESTAMP(3),
  window_size_seconds INT,
  product_id BIGINT,
  order_count BIGINT,
  order_amount_cents BIGINT,
  review_count BIGINT,
  negative_review_count BIGINT,
  avg_rating DECIMAL(10, 6),
  negative_review_pct DECIMAL(10, 6)
) WITH (
  'connector' = 'kafka',
  'topic' = '{topic}',
  'properties.bootstrap.servers' = '{bootstrap}',
  'format' = 'json',
  'json.timestamp-format.standard' = 'SQL',
  'sink.delivery-guarantee' = 'at-least-once'
)
