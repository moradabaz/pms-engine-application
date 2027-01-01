"""PostgreSQL-backed progress shared by Kafka history consumers."""
import logging
import os
from urllib.parse import urlparse

LOG = logging.getLogger('pms.history')


def postgres_uri():
    uri = os.environ.get('PMS_ICEBERG_CATALOG_URL', '')
    if urlparse(uri).scheme != 'postgresql+psycopg':
        raise ValueError('PMS_ICEBERG_CATALOG_URL must use postgresql+psycopg')
    return uri.replace('postgresql+psycopg://', 'postgresql://', 1)


def validate_offset(stored, beginning, end, allow_retained_start=False):
    """Return the next offset or stop if Kafka retention removed progress."""
    if stored is None:
        if beginning != 0:
            if not allow_retained_start:
                raise RuntimeError('History cannot start: Kafka retention already removed earlier records')
            LOG.warning(
                'Starting new history consumer at retained Kafka offset %s; '
                'earlier events need a source backfill', beginning
            )
        return beginning
    if stored < beginning:
        raise RuntimeError('History gap: Kafka removed records before the stored checkpoint')
    if stored > end:
        raise RuntimeError('History checkpoint is beyond the Kafka log; topic may have been reset')
    return stored


def read_progress(conn, consumer_name, topic, partition):
    with conn.cursor() as cur:
        cur.execute(
            '''SELECT next_offset FROM iceberg_catalog.price_history_offsets
               WHERE consumer_name=%s AND topic=%s AND partition_id=%s''',
            (consumer_name, topic, partition),
        )
        row = cur.fetchone()
        return row[0] if row else None


def save_progress(conn, consumer_name, topic, partition, next_offset):
    with conn.cursor() as cur:
        cur.execute(
            '''INSERT INTO iceberg_catalog.price_history_offsets
                   (consumer_name, topic, partition_id, next_offset)
               VALUES (%s,%s,%s,%s)
               ON CONFLICT (consumer_name, topic, partition_id) DO UPDATE
               SET next_offset=EXCLUDED.next_offset, updated_at=now()
               WHERE iceberg_catalog.price_history_offsets.next_offset <= EXCLUDED.next_offset
               RETURNING next_offset''',
            (consumer_name, topic, partition, next_offset),
        )
        if cur.fetchone() is None:
            raise RuntimeError('Refusing to move a history checkpoint backwards')
