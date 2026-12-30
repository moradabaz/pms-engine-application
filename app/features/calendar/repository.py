"""Operational data needed to build the nightly calendar."""
from app.infrastructure.postgres import db


def load_calendar(property_manager_id, start, end, offset):
    with db() as conn:
        units = conn.execute('''SELECT a.apartment_id, a.name, a.latitude, a.longitude, s.city, s.neighborhood, s.property_type, s.bedrooms
            FROM pms.accommodation a JOIN public.apartment_market_segments s USING (apartment_id)
            WHERE a.property_manager_id=%s ORDER BY a.apartment_id LIMIT 10 OFFSET %s''', (property_manager_id, offset)).fetchall()
        total = conn.execute('SELECT count(*) AS total FROM pms.accommodation WHERE property_manager_id=%s', (property_manager_id,)).fetchone()['total']
        ids = [row['apartment_id'] for row in units]
        reservations = conn.execute('''SELECT reservation_id, apartment_id, check_in, check_out, revenue_eur, status, channel, guests, source
          FROM pms.reservation WHERE property_manager_id=%s AND apartment_id=ANY(%s) AND status='confirmed'
          AND check_in < %s AND check_out > %s''', (property_manager_id, ids, end, start)).fetchall()
        strategies = {r['apartment_id']: r['version'] for r in conn.execute('''SELECT apartment_id, max(version) AS version
            FROM pms.pricing_strategies WHERE apartment_id=ANY(%s) GROUP BY apartment_id''', (ids,)).fetchall()}
        overrides = {(r['apartment_id'], r['target_date'].isoformat()): r for r in conn.execute('''SELECT * FROM pms.manual_overrides
            WHERE apartment_id=ANY(%s) AND target_date >= %s AND target_date < %s AND valid_until > now()''', (ids, start, end)).fetchall()}
    return units, total, reservations, strategies, overrides
