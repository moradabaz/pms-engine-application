"""Persist Kafka price decisions to Iceberg, using PostgreSQL for progress.

This first-cut worker intentionally supports one partition and one active
writer. It fails closed if retained Kafka offsets no longer cover its progress.
Iceberg merges are replayed by decision_id if the process stops before its
PostgreSQL progress update; delivery is at least once, not exactly once.
"""
import argparse
from datetime import datetime, timezone
import json
import logging
import os
import socket
import time
from urllib.parse import urlparse

from kafka import KafkaConsumer, TopicPartition
import psycopg
from shared_schemas.price_decision import PriceDecision
from lakehouse_consumer.iceberg_writer import ensure_table, merge_rows
from lakehouse_consumer.settings import ConsumerSettings
from lakehouse_consumer.transform import row_from_new_image
from run_postgres_catalog import postgres_catalog

LOG = logging.getLogger('pms.history')


def postgres_uri():
    uri = os.environ.get('PMS_ICEBERG_CATALOG_URL', '')
    if urlparse(uri).scheme != 'postgresql+psycopg':
        raise ValueError('PMS_ICEBERG_CATALOG_URL must use postgresql+psycopg')
    return uri.replace('postgresql+psycopg://', 'postgresql://', 1)


def validate_offset(stored, beginning, end, allow_retained_start=False):
    """Return the next offset or stop if the retained log cannot cover it."""
    if stored is None:
        if beginning != 0:
            if not allow_retained_start:
                raise RuntimeError('History cannot start: Kafka retention already removed earlier records')
            LOG.warning('Starting new history consumer at retained Kafka offset %s; earlier events need a source backfill', beginning)
        return beginning
    if stored < beginning:
        raise RuntimeError('History gap: Kafka removed records before the stored checkpoint')
    if stored > end:
        raise RuntimeError('History checkpoint is beyond the Kafka log; topic may have been reset')
    return stored


def read_progress(conn, consumer_name, topic, partition):
    with conn.cursor() as cur:
        cur.execute('''SELECT next_offset FROM iceberg_catalog.price_history_offsets
            WHERE consumer_name=%s AND topic=%s AND partition_id=%s''',
            (consumer_name, topic, partition))
        row = cur.fetchone()
        return row[0] if row else None


def save_progress(conn, consumer_name, topic, partition, next_offset):
    with conn.cursor() as cur:
        cur.execute('''INSERT INTO iceberg_catalog.price_history_offsets
            (consumer_name, topic, partition_id, next_offset)
            VALUES (%s,%s,%s,%s)
            ON CONFLICT (consumer_name, topic, partition_id) DO UPDATE
            SET next_offset=EXCLUDED.next_offset, updated_at=now()
            WHERE iceberg_catalog.price_history_offsets.next_offset <= EXCLUDED.next_offset
            RETURNING next_offset''', (consumer_name, topic, partition, next_offset))
        if cur.fetchone() is None:
            raise RuntimeError('Refusing to move a history checkpoint backwards')


def rows_for_batch(messages):
    """Validate events and deduplicate identical decision IDs inside a batch."""
    events = {}
    for message in messages:
        parsed = PriceDecision.model_validate_json(message.value)
        event = parsed.model_dump(mode='json')
        decision_id = event['decision_id']
        canonical = json.dumps(event, sort_keys=True, separators=(',', ':'))
        if decision_id in events and events[decision_id][0] != canonical:
            raise ValueError('Conflicting payloads share a decision_id')
        events[decision_id] = (canonical, event)
    ingested_at = datetime.now(timezone.utc)
    # The reused Iceberg schema calls this field dynamodb_event_name. Use an
    # explicit KAFKA value so it is never mistaken for a DynamoDB event.
    return [row_from_new_image(event, 'KAFKA', ingested_at) for _, event in events.values()]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--check', action='store_true', help='Verify Kafka and the PostgreSQL checkpoint without writing to S3')
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    topic = os.getenv('PMS_PRICE_HISTORY_TOPIC', 'price-decision-events.v1')
    name = os.getenv('PMS_PRICE_HISTORY_CONSUMER', 'pms-price-history')
    bootstrap = os.getenv('PMS_KAFKA_BOOTSTRAP', 'kafka:29092')
    batch_size = int(os.getenv('PMS_HISTORY_BATCH_SIZE', '1000'))
    flush_seconds = float(os.getenv('PMS_HISTORY_FLUSH_SECONDS', '30'))
    allow_retained_start = os.getenv('PMS_HISTORY_ALLOW_RETAINED_START', '').lower() == 'true'
    if not 1 <= batch_size <= 5000 or not 1 <= flush_seconds <= 300:
        raise ValueError('History batch size or flush interval is outside the demo limits')
    settings = ConsumerSettings()
    conn = psycopg.connect(postgres_uri(), autocommit=True, connect_timeout=5,
                           keepalives=1, keepalives_idle=10, keepalives_interval=5,
                           keepalives_count=2, tcp_user_timeout=15000)
    # Readiness is read-only and can run alongside the current writer.
    # Only an actual writer takes the exclusive lock.
    if not args.check:
        with conn.cursor() as cur:
            cur.execute('SELECT pg_try_advisory_lock(hashtextextended(%s, 0))', (f'pms-history:{name}:{topic}',))
            if not cur.fetchone()[0]:
                raise RuntimeError('Another writer already owns this history consumer and topic')
    socket_options = list(KafkaConsumer.DEFAULT_CONFIG['socket_options'])
    socket_options += [(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)]
    if hasattr(socket, 'TCP_USER_TIMEOUT'):
        socket_options.append((socket.IPPROTO_TCP, socket.TCP_USER_TIMEOUT, 15000))
    consumer = KafkaConsumer(bootstrap_servers=bootstrap, group_id=None, enable_auto_commit=False,
                             auto_offset_reset='none', api_version_auto_timeout_ms=10000,
                             request_timeout_ms=15000, socket_options=socket_options)
    try:
        deadline = time.monotonic() + 60
        partitions = None
        while time.monotonic() < deadline:
            partitions = consumer.partitions_for_topic(topic)
            if partitions:
                break
            time.sleep(1)
        if partitions != {0}:
            raise RuntimeError('The demo history worker requires exactly partition 0')
        partition = TopicPartition(topic, 0)
        consumer.assign([partition])
        beginning = consumer.beginning_offsets([partition])[partition]
        end = consumer.end_offsets([partition])[partition]
        next_offset = validate_offset(
            read_progress(conn, name, topic, 0), beginning, end, allow_retained_start
        )
        consumer.seek(partition, next_offset)
        if args.check:
            print(f'Kafka history readiness OK: topic={topic} partition=0 next_offset={next_offset}')
            return
        # Do not create an S3 table until Kafka retention has been checked.
        catalog = postgres_catalog(settings)
        table = ensure_table(catalog, settings)
        LOG.info('History consumer ready; topic=%s partition=0 next_offset=%s', topic, next_offset)
        batch = []
        opened_at = None
        last_db_check = time.monotonic()
        while True:
            if time.monotonic() - last_db_check >= 10:
                # Detect half-open PostgreSQL sessions and lost advisory locks
                # even when Kafka is idle. Docker restarts a failed worker.
                with conn.cursor() as cur:
                    cur.execute('SELECT 1')
                last_db_check = time.monotonic()
            messages = consumer.poll(timeout_ms=1000, max_records=max(1, batch_size-len(batch)))
            for records in messages.values():
                if records and opened_at is None:
                    opened_at = time.monotonic()
                batch.extend(records)
            if not batch or (len(batch) < batch_size and time.monotonic() - opened_at < flush_seconds):
                continue
            # A dropped Postgres connection also drops the advisory lock.
            # Stop before touching S3 if the owning connection is unavailable.
            with conn.cursor() as cur:
                cur.execute('SELECT 1')
            rows = rows_for_batch(batch)
            table.refresh()
            merge_rows(table, rows)
            save_progress(conn, name, topic, 0, batch[-1].offset + 1)
            LOG.info('History batch persisted; records=%s distinct_decisions=%s next_offset=%s',
                     len(batch), len(rows), batch[-1].offset + 1)
            batch = []
            opened_at = None
    finally:
        consumer.close()
        conn.close()


if __name__ == '__main__':
    main()
