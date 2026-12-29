-- Keep only events that pass the business rules. An event with a NULL in a required field fails.
CREATE TEMPORARY VIEW valid_events AS
SELECT *
FROM shopil_events
WHERE (kind = 'order' AND amount_cents >= 0)
   OR (kind = 'review' AND rating BETWEEN 1 AND 5 AND TRIM(`text`) <> '')
