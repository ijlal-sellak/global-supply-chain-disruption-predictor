CREATE TABLE IF NOT EXISTS week7_events (
 event_id TEXT PRIMARY KEY,
 order_id TEXT NOT NULL,
 event_time TIMESTAMPTZ NOT NULL,
 payload JSONB NOT NULL,
 fingerprint TEXT NOT NULL,
 first_run TEXT NOT NULL,
 first_batch BIGINT NOT NULL,
 source_topic TEXT NOT NULL,
 kafka_partition INTEGER NOT NULL,
 kafka_offset BIGINT NOT NULL,
 stored_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS week7_batches (
 run_id TEXT NOT NULL,
 batch_id BIGINT NOT NULL,
 result JSONB NOT NULL,
 committed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 PRIMARY KEY (run_id,batch_id)
);

CREATE TABLE IF NOT EXISTS week7_runs (
 run_id TEXT PRIMARY KEY,
 configuration JSONB NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
