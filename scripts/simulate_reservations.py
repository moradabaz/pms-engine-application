"""Generate bounded synthetic reservations in the demo database."""
import logging
import os
import random
import time
from datetime import date, timedelta
from decimal import Decimal

import psycopg
from psycopg.rows import dict_row

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
DSN = os.environ['DATABASE_URL']
INTERVAL = max(10, int(os.getenv('SIMULATION_INTERVAL_SECONDS', '30')))


def insert(conn, apartment, start, duration, nightly):
    """Use a savepoint so a conflicting candidate never aborts other work."""
    try:
        with conn.transaction():
            conn.execute('SELECT 1 FROM pms.accommodation WHERE apartment_id=%s FOR UPDATE', (apartment['apartment_id'],))
            conn.execute('''INSERT INTO pms.reservation
                (property_manager_id, apartment_id, check_in, check_out, channel, guests, revenue_eur, source)
                VALUES (%s, %s, %s, %s, %s, %s, %s, 'simulated')''',
                (apartment['property_manager_id'], apartment['apartment_id'], start,
                 start + timedelta(days=duration), random.choice(('direct', 'airbnb', 'booking')), 2,
                 Decimal(nightly) * duration))
        return True
    except psycopg.errors.ExclusionViolation:
        return False


def initialize():
    with psycopg.connect(DSN, row_factory=dict_row) as conn:
        conn.execute('SELECT pg_advisory_xact_lock(319282)')
        if conn.execute("SELECT 1 FROM pms_meta.simulation_state WHERE name='initial_reservations_v1'").fetchone():
            return
        apartments = conn.execute('SELECT apartment_id, property_manager_id FROM pms.accommodation ORDER BY apartment_id').fetchall()
        created = 0
        for i, apartment in enumerate(apartments):
            for offset in (i % 7, 11 + i % 9):
                created += insert(conn, apartment, date.today() + timedelta(days=offset), 2 + i % 3, 110 + (i % 8) * 10)
        conn.execute("INSERT INTO pms_meta.simulation_state (name) VALUES ('initial_reservations_v1')")
        logging.info('Initial simulation created %s reservations', created)


def cancel_random(conn):
    row = conn.execute("""SELECT reservation_id FROM pms.reservation
        WHERE source='simulated' AND status='confirmed' AND check_in > current_date
        ORDER BY random() LIMIT 1""").fetchone()
    if not row:
        return False
    cancelled = conn.execute("""UPDATE pms.reservation SET status='cancelled',
        version=version+1, updated_at=now() WHERE reservation_id=%s
        AND source='simulated' AND status='confirmed' RETURNING apartment_id, check_in""",
        (row['reservation_id'],)).fetchone()
    if cancelled:
        logging.info('Cancelled simulated reservation for %s starting %s', cancelled['apartment_id'], cancelled['check_in'])
    return bool(cancelled)


def tick():
    with psycopg.connect(DSN, row_factory=dict_row) as conn:
        if random.random() < 0.25 and cancel_random(conn):
            return
        apartments = conn.execute('SELECT apartment_id, property_manager_id FROM pms.accommodation ORDER BY apartment_id').fetchall()
        if not apartments:
            return
        # Bounded attempts; failures from already occupied dates are expected.
        for _ in range(10):
            a = random.choice(apartments)
            start = date.today() + timedelta(days=random.randrange(1, 28))
            if insert(conn, a, start, random.choice((2, 3, 4)), random.randrange(100, 201, 10)):
                logging.info('Created simulated reservation for %s starting %s', a['apartment_id'], start)
                return
        logging.info('No free interval found in this cycle')


def main():
    while True:
        try:
            initialize()
            time.sleep(INTERVAL)
            tick()
        except Exception:
            logging.exception('Reservation simulator failed; will retry')
            time.sleep(INTERVAL)


if __name__ == '__main__':
    main()
