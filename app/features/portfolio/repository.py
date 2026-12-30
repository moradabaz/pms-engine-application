"""Portfolio reads from the operational PMS database."""
from app.infrastructure.postgres import db


def list_portfolios():
    with db() as conn:
        return conn.execute('SELECT property_manager_id, company_name FROM pms.property_manager ORDER BY property_manager_id').fetchall()


def get_overview(property_manager_id):
    with db() as conn:
        return conn.execute("""SELECT
            (SELECT count(*) FROM pms.accommodation WHERE property_manager_id=%s) AS apartments,
            (SELECT count(*) FROM pms.reservation WHERE property_manager_id=%s AND status='confirmed' AND check_out > current_date) AS confirmed_reservations,
            (SELECT count(*) FROM pms.reservation WHERE property_manager_id=%s AND status='cancelled') AS cancelled_reservations""",
            (property_manager_id, property_manager_id, property_manager_id)).fetchone()


def list_apartments(property_manager_id, offset, limit):
    with db() as conn:
        return conn.execute('''SELECT a.apartment_id, a.name, a.latitude, a.longitude, s.city, s.neighborhood, s.property_type, s.bedrooms
            FROM pms.accommodation a JOIN public.apartment_market_segments s USING (apartment_id)
            WHERE a.property_manager_id=%s ORDER BY a.apartment_id LIMIT %s OFFSET %s''',
            (property_manager_id, limit, offset)).fetchall()
