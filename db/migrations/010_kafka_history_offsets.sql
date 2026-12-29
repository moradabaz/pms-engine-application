-- A consumer commits an offset only after its Iceberg batch has completed.
CREATE TABLE IF NOT EXISTS iceberg_catalog.price_history_offsets (
    consumer_name TEXT NOT NULL,
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL CHECK (partition_id >= 0),
    next_offset BIGINT NOT NULL CHECK (next_offset >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_name, topic, partition_id)
);
