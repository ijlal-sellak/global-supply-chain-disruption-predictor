-- 1. Total number of records

SELECT COUNT(*) AS total_records
FROM prediction_events;


-- 2. Number of distinct events

SELECT COUNT(DISTINCT event_id) AS distinct_events
FROM prediction_events;


-- 3. Search for duplicates

SELECT
    event_id,
    model_version,
    COUNT(*) AS occurrences
FROM prediction_events
GROUP BY event_id, model_version
HAVING COUNT(*) > 1;


-- 4. Display the latest predictions

SELECT
    event_id,
    order_id,
    predicted_late,
    risk_score,
    model_version,
    predicted_at,
    source_topic
FROM prediction_events
ORDER BY predicted_at DESC
LIMIT 10;


-- 5. Check invalid prediction values

SELECT *
FROM prediction_events
WHERE predicted_late NOT IN (0, 1)
   OR risk_score < 0
   OR risk_score > 1;