"""Reservation writes against the PMS operational store."""
from app.infrastructure.postgres import db


def create(reservation):
    with db() as conn:
        exists = conn.execute('SELECT 1 FROM pms.accommodation WHERE property_manager_id=%s AND apartment_id=%s FOR UPDATE', (reservation.property_manager_id, reservation.apartment_id)).fetchone()
        if not exists:
            return None
        return conn.execute('''INSERT INTO pms.reservation (property_manager_id, apartment_id, check_in, check_out, guests, channel, revenue_eur)
            VALUES (%s,%s,%s,%s,%s,%s,%s) RETURNING *''',
            (reservation.property_manager_id, reservation.apartment_id, reservation.check_in, reservation.check_out,
             reservation.guests, reservation.channel, reservation.revenue_eur)).fetchone()


def cancel(reservation_id, property_manager_id):
    with db() as conn:
        return conn.execute('''UPDATE pms.reservation SET status='cancelled', version=version+1, updated_at=now()
            WHERE reservation_id=%s AND property_manager_id=%s AND status='confirmed' RETURNING *''',
            (reservation_id, property_manager_id)).fetchone()
