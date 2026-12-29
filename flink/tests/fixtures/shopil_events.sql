-- Test source. It stops at the end of the topic, so every query finishes.
-- The clock moves after every event, so a late event is late in every run.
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
  'scan.watermark.emit.strategy' = 'on-event',
  'format' = 'json',
  'json.timestamp-format.standard' = 'SQL'
)
