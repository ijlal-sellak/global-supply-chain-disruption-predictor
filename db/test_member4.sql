
BEGIN;

-- Premier enregistrement de test
INSERT INTO prediction_events (
    order_id,
    event_id,
    event_time,
    predicted_late,
    risk_score,
    model_version,
    source_topic
)
VALUES (
    'TEST-M4-001',
    'TEST-EVENT-001',
    CURRENT_TIMESTAMP,
    1,
    0.87,
    'test-v1',
    'test_topic'
)
ON CONFLICT (order_id, model_version)
DO UPDATE SET
    predicted_late = EXCLUDED.predicted_late,
    risk_score = EXCLUDED.risk_score,
    scored_at = CURRENT_TIMESTAMP;

-- Rejouer exactement la meme commande
INSERT INTO prediction_events (
    order_id,
    event_id,
    event_time,
    predicted_late,
    risk_score,
    model_version,
    source_topic
)
VALUES (
    'TEST-M4-001',
    'TEST-EVENT-001',
    CURRENT_TIMESTAMP,
    1,
    0.87,
    'test-v1',
    'test_topic'
)
ON CONFLICT (order_id, model_version)
DO UPDATE SET
    predicted_late = EXCLUDED.predicted_late,
    risk_score = EXCLUDED.risk_score,
    scored_at = CURRENT_TIMESTAMP;

-- Verifier le nombre de lignes pour cette commande
SELECT
    order_id,
    model_version,
    COUNT(*) AS number_of_rows
FROM prediction_events
WHERE order_id = 'TEST-M4-001'
GROUP BY order_id, model_version;

-- Annuler les donnees synthetiques apres le test
ROLLBACK;
