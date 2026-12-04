
CREATE TABLE IF NOT EXISTS prediction_events (
    order_id TEXT NOT NULL,
    event_id TEXT,
    event_time TIMESTAMPTZ,
    predicted_late SMALLINT NOT NULL
        CHECK (predicted_late IN (0, 1)),
    risk_score DOUBLE PRECISION
        CHECK (risk_score >= 0 AND risk_score <= 1),
    model_version TEXT NOT NULL,
    scored_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    source_topic TEXT NOT NULL DEFAULT 'supply_chain_events',

    PRIMARY KEY (order_id, model_version)
);

CREATE INDEX IF NOT EXISTS idx_prediction_events_scored_at
ON prediction_events (scored_at);

CREATE INDEX IF NOT EXISTS idx_prediction_events_predicted_late
ON prediction_events (predicted_late);
