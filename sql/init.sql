-- =====================================================
-- GLOBAL SUPPLY CHAIN DISRUPTION PREDICTOR
-- WEEK 5 - MEMBER 4
-- PostgreSQL schema and migration
-- =====================================================

-- 1. Create the prediction table if it does not exist

CREATE TABLE IF NOT EXISTS prediction_events (
    event_id TEXT NOT NULL,
    order_id TEXT NOT NULL,
    event_time TIMESTAMPTZ,
    shipping_mode TEXT,
    destination_country TEXT,
    destination_region TEXT,
    market TEXT,
    predicted_late SMALLINT NOT NULL
        CHECK (predicted_late IN (0, 1)),
    risk_score DOUBLE PRECISION
        CHECK (risk_score >= 0 AND risk_score <= 1),
    model_version TEXT NOT NULL,
    predicted_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    source_topic TEXT NOT NULL DEFAULT 'supply_chain_week5_test',
    PRIMARY KEY (event_id, model_version)
);

-- 2. Adapt an existing Week 4 table if necessary

ALTER TABLE prediction_events
ADD COLUMN IF NOT EXISTS event_id TEXT;

ALTER TABLE prediction_events
ADD COLUMN IF NOT EXISTS shipping_mode TEXT;

ALTER TABLE prediction_events
ADD COLUMN IF NOT EXISTS destination_country TEXT;

ALTER TABLE prediction_events
ADD COLUMN IF NOT EXISTS destination_region TEXT;

ALTER TABLE prediction_events
ADD COLUMN IF NOT EXISTS market TEXT;

ALTER TABLE prediction_events
ADD COLUMN IF NOT EXISTS predicted_at TIMESTAMPTZ;

ALTER TABLE prediction_events
ADD COLUMN IF NOT EXISTS source_topic TEXT
DEFAULT 'supply_chain_week5_test';

-- 3. Migrate old timestamps if the previous column exists

DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'prediction_events'
          AND column_name = 'scored_at'
    ) THEN
        EXECUTE '
            UPDATE prediction_events
            SET predicted_at = scored_at
            WHERE predicted_at IS NULL
              AND scored_at IS NOT NULL
        ';
    END IF;
END $$;

-- 4. Complete missing timestamps in legacy records

UPDATE prediction_events
SET predicted_at = CURRENT_TIMESTAMP
WHERE predicted_at IS NULL;

ALTER TABLE prediction_events
ALTER COLUMN predicted_at SET DEFAULT CURRENT_TIMESTAMP;

ALTER TABLE prediction_events
ALTER COLUMN predicted_at SET NOT NULL;

-- 5. Create a unique index for idempotent insertion

CREATE UNIQUE INDEX IF NOT EXISTS
idx_prediction_event_model_unique
ON prediction_events (event_id, model_version);

-- 6. Create indexes for analytical queries

CREATE INDEX IF NOT EXISTS idx_prediction_event_time
ON prediction_events (event_time);

CREATE INDEX IF NOT EXISTS idx_prediction_country
ON prediction_events (destination_country);

CREATE INDEX IF NOT EXISTS idx_prediction_risk
ON prediction_events (predicted_late);

-- 7. KPI VIEW: total prediction volume

CREATE OR REPLACE VIEW v_week5_prediction_volume AS
SELECT
    COUNT(*) AS total_predictions,
    COUNT(*) FILTER (WHERE predicted_late = 1)
        AS risk_predictions,
    COUNT(*) FILTER (WHERE predicted_late = 0)
        AS non_risk_predictions
FROM prediction_events;

-- 8. KPI VIEW: risk distribution

CREATE OR REPLACE VIEW v_week5_risk_distribution AS
SELECT
    CASE
        WHEN predicted_late = 1 THEN 'Risk predicted'
        ELSE 'No risk predicted'
    END AS risk_category,
    COUNT(*) AS total_predictions,
    ROUND(
        100.0 * COUNT(*) /
        NULLIF((SELECT COUNT(*) FROM prediction_events), 0),
        2
    ) AS percentage
FROM prediction_events
GROUP BY predicted_late;

-- 9. KPI VIEW: daily prediction evolution

CREATE OR REPLACE VIEW v_week5_daily_risk AS
SELECT
    DATE(predicted_at) AS prediction_date,
    COUNT(*) AS total_predictions,
    COUNT(*) FILTER (WHERE predicted_late = 1)
        AS risk_predictions,
    ROUND(
        100.0 * AVG(predicted_late),
        2
    ) AS risk_percentage
FROM prediction_events
GROUP BY DATE(predicted_at);

-- 10. KPI VIEW: predictions by destination country

CREATE OR REPLACE VIEW v_week5_risk_by_country AS
SELECT
    COALESCE(destination_country, 'Unknown')
        AS destination_country,
    COUNT(*) AS total_predictions,
    COUNT(*) FILTER (WHERE predicted_late = 1)
        AS risk_predictions,
    ROUND(
        100.0 * AVG(predicted_late),
        2
    ) AS risk_percentage
FROM prediction_events
GROUP BY destination_country;