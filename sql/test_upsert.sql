BEGIN;

-- First insertion

INSERT INTO prediction_events (
    event_id,
    order_id,
    predicted_late,
    risk_score,
    model_version,
    predicted_at,
    source_topic
)
VALUES (
    'EVT_MEMBER4_TEST_001',
    'ORDER_MEMBER4_TEST_001',
    1,
    0.87,
    'v1.0',
    CURRENT_TIMESTAMP,
    'supply_chain_week5_test'
)
ON CONFLICT (event_id, model_version)
DO UPDATE SET
    predicted_late = EXCLUDED.predicted_late,
    risk_score = EXCLUDED.risk_score,
    predicted_at = CURRENT_TIMESTAMP;

-- Second insertion of the same event

INSERT INTO prediction_events (
    event_id,
    order_id,
    predicted_late,
    risk_score,
    model_version,
    predicted_at,
    source_topic
)
VALUES (
    'EVT_MEMBER4_TEST_001',
    'ORDER_MEMBER4_TEST_001',
    1,
    0.87,
    'v1.0',
    CURRENT_TIMESTAMP,
    'supply_chain_week5_test'
)
ON CONFLICT (event_id, model_version)
DO UPDATE SET
    predicted_late = EXCLUDED.predicted_late,
    risk_score = EXCLUDED.risk_score,
    predicted_at = CURRENT_TIMESTAMP;

-- Verify the number of records

SELECT
    event_id,
    model_version,
    COUNT(*) AS occurrences
FROM prediction_events
WHERE event_id = 'EVT_MEMBER4_TEST_001'
GROUP BY event_id, model_version;

ROLLBACK;