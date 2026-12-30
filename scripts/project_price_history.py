"""Project retained Kafka price decisions into PostgreSQL for low-latency UI reads."""
from datetime import date, datetime
import json
import logging
import os
import time

from kafka import KafkaConsumer
import psycopg

LOG = logging.getLogger('pms.price_history_projection')
INSERT_SQL = """INSERT INTO pms.price_decision_history
    (decision_id, apartment_id, target_date, decided_at, suggested_price_eur)
    VALUES (%s, %s, %s, %s, %s)
    ON CONFLICT (decision_id) DO UPDATE SET
      apartment_id=EXCLUDED.apartment_id, target_date=EXCLUDED.target_date,
      decided_at=EXCLUDED.decided_at, suggested_price_eur=EXCLUDED.suggested_price_eur,
      projected_at=now()"""


def row_from_event(raw):
    event = json.loads(raw)
    try:
        return (
            str(event['decision_id']),
            str(event['apartment_id']),
            date.fromisoformat(event['target_date']),
            datetime.fromisoformat(event['decided_at'].replace('Z', '+00:00')),
            float(event['output']['suggested_price_eur']),
        )
    except (KeyError, TypeError, ValueError, AttributeError) as exc:
        raise ValueError('Invalid price decision event') from exc


def main():
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    topic = os.getenv('PMS_PRICE_HISTORY_TOPIC', 'price-decision-events.v1')
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=os.getenv('PMS_KAFKA_BOOTSTRAP', 'kafka:29092'),
        group_id=os.getenv('PMS_PRICE_HISTORY_PROJECTION_GROUP', 'pms-ui-price-history-v1'),
        enable_auto_commit=False,
        auto_offset_reset='earliest',
        value_deserializer=lambda value: value,
        max_poll_records=250,
        consumer_timeout_ms=1000,
    )
    database_url = os.environ['DATABASE_URL']
    conn = psycopg.connect(database_url, autocommit=False, connect_timeout=5)
    try:
        while True:
            messages = consumer.poll(timeout_ms=1000, max_records=250)
            if not messages:
                continue
            batch = [row_from_event(message.value) for records in messages.values() for message in records]
            try:
                with conn.transaction():
                    with conn.cursor() as cur:
                        cur.executemany(INSERT_SQL, batch)
                consumer.commit()
                LOG.info('Projected %s price decisions', len(batch))
            except Exception:
                conn.rollback()
                LOG.exception('Projection failed; Kafka offsets were not committed')
                time.sleep(2)
                raise
    finally:
        consumer.close()
        conn.close()


if __name__ == '__main__':
    main()
