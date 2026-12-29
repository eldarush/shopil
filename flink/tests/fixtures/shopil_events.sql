-- Test source. It stops at the end of the topic, so every query finishes.
CREATE TEMPORARY TABLE shopil_events (
  event_id STRING,
  kind STRING,
  event_time TIMESTAMP(3),
  product_id BIGINT,
  amount_cents BIGINT,
  rating INT,
  `text` STRING,
  proc_time AS PROCTIME(),
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = '{topic}',
  'properties.bootstrap.servers' = '{bootstrap}',
  'scan.startup.mode' = 'earliest-offset',
  'scan.bounded.mode' = 'latest-offset',
  'format' = 'json',
  'json.timestamp-format.standard' = 'SQL'
)
