"""Manager pricing settings stored in the PMS operational database."""
from app.infrastructure.postgres import db


def create_strategy(apartment_id, strategy):
    with db() as conn:
        row = conn.execute('SELECT apartment_id FROM pms.accommodation WHERE property_manager_id=%s AND apartment_id=%s FOR UPDATE',
                           (strategy.property_manager_id, apartment_id)).fetchone()
        if not row:
            return None
        return conn.execute('''INSERT INTO pms.pricing_strategies (apartment_id, version, target_margin, competitiveness_discount)
            SELECT %s, COALESCE(MAX(version),0)+1, %s, %s FROM pms.pricing_strategies WHERE apartment_id=%s RETURNING *''',
            (apartment_id, strategy.target_margin, strategy.competitiveness_discount, apartment_id)).fetchone()


def save_override(apartment_id, override):
    with db() as conn:
        exists = conn.execute('SELECT apartment_id FROM pms.accommodation WHERE property_manager_id=%s AND apartment_id=%s FOR UPDATE',
                              (override.property_manager_id, apartment_id)).fetchone()
        if not exists:
            return None
        row = conn.execute("""INSERT INTO pms.manual_overrides
            (apartment_id, target_date, override_price_eur, reason, authorized_by, valid_until)
            VALUES (%s,%s,%s,%s,%s,%s)
            ON CONFLICT (apartment_id, target_date) DO UPDATE SET
            override_price_eur=EXCLUDED.override_price_eur, reason=EXCLUDED.reason,
            authorized_by=EXCLUDED.authorized_by, valid_until=EXCLUDED.valid_until, updated_at=now()
            RETURNING *""", (apartment_id, override.target_date, override.override_price_eur,
            override.reason, override.authorized_by, override.valid_until)).fetchone()
        conn.execute("""INSERT INTO pms.manual_override_audit
            (apartment_id, target_date, override_price_eur, reason, authorized_by, valid_until)
            VALUES (%s,%s,%s,%s,%s,%s)""", (apartment_id, override.target_date,
            override.override_price_eur, override.reason, override.authorized_by, override.valid_until))
        return row
