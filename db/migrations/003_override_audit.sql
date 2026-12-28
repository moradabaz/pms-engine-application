CREATE TABLE pms.manual_override_audit (
    audit_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    apartment_id TEXT NOT NULL REFERENCES pms.accommodation(apartment_id),
    target_date DATE NOT NULL,
    override_price_eur NUMERIC(10,2) NOT NULL CHECK (override_price_eur >= 0),
    reason TEXT NOT NULL,
    authorized_by TEXT NOT NULL,
    valid_until TIMESTAMPTZ NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
