-- Keep the first copy of each event to reach Flink. Later copies never change it,
-- so the result is append-only and event_time still drives the windows.
CREATE TEMPORARY VIEW unique_events AS
SELECT event_id, kind, event_time, product_id, amount_cents, rating, `text`
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY proc_time ASC) AS copy_number
  FROM valid_events
)
WHERE copy_number = 1
