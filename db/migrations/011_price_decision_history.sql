-- Query-friendly projection of the retained Kafka decision log for the UI.
CREATE TABLE IF NOT EXISTS pms.price_decision_history (
    decision_id TEXT PRIMARY KEY,
    apartment_id TEXT NOT NULL REFERENCES pms.accommodation(apartment_id) ON DELETE CASCADE,
    target_date DATE NOT NULL,
    decided_at TIMESTAMPTZ NOT NULL,
    suggested_price_eur NUMERIC(12, 2) NOT NULL CHECK (suggested_price_eur >= 0),
    projected_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS price_decision_history_apartment_night_time_idx
    ON pms.price_decision_history (apartment_id, target_date, decided_at DESC);
