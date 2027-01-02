"""Write Kafka price decisions to immutable, compressed Bronze objects in S3."""
import argparse
import base64
from collections import defaultdict
from datetime import datetime, timezone
import gzip
import json
import logging
import os
import socket
import time
from urllib.parse import quote, urlparse

from kafka import KafkaConsumer, TopicPartition
from kafka.errors import KafkaTimeoutError
import psycopg

from history_checkpoint import postgres_uri, read_progress, save_progress, validate_offset
from history_recovery import RecoveringS3, supervise

LOG = logging.getLogger('pms.history.bronze')


def utc_date(timestamp_ms, fallback):
    if timestamp_ms is None or timestamp_ms < 0:
        return fallback.date().isoformat()
    return datetime.fromtimestamp(timestamp_ms / 1000, tz=timezone.utc).date().isoformat()


def payload_value(raw):
    if raw is None:
        return None, 'null'
    try:
        return raw.decode('utf-8'), 'utf-8'
    except UnicodeDecodeError:
        return base64.b64encode(raw).decode('ascii'), 'base64'


def object_key(prefix, topic, partition, date_key, records):
    offsets = [record.offset for record in records]
    resource = quote(topic, safe='')
    return (
        f'{prefix.rstrip("/")}/ingest_date={date_key}/resource_name={resource}/'
        f'kafka_partition={partition}/offset_start={min(offsets)}_'
        f'offset_end_exclusive={max(offsets) + 1}.jsonl.gz'
    )


def write_batch(s3, bucket, prefix, topic, partition, messages, loaded_at):
    """Write one deterministic gzip JSONL object for each Kafka timestamp date."""
    by_date = defaultdict(list)
    for message in messages:
        date_key = utc_date(message.timestamp, loaded_at)
        raw_payload, encoding = payload_value(message.value)
        record = {
            '_loaded_at': loaded_at.isoformat().replace('+00:00', 'Z'),
            'resource_name': topic,
            'kafka_topic': topic,
            'kafka_partition': partition,
            'kafka_offset': message.offset,
            'kafka_timestamp_ms': message.timestamp,
            'payload_encoding': encoding,
            'payload': raw_payload,
        }
        by_date[date_key].append((message, record))

    object_count = 0
    stored_bytes = 0
    for date_key, entries in by_date.items():
        date_messages = [message for message, _ in entries]
        rows = [record for _, record in entries]
        body = ''.join(
            json.dumps(row, ensure_ascii=False, separators=(',', ':')) + '\n'
            for row in rows
        ).encode('utf-8')
        compressed = gzip.compress(body, mtime=0)
        key = object_key(prefix, topic, partition, date_key, date_messages)
        s3.put_object(
            Bucket=bucket,
            Key=key,
            Body=compressed,
            ContentType='application/x-ndjson',
            ContentEncoding='gzip',
        )
        object_count += 1
        stored_bytes += len(compressed)
    return object_count, stored_bytes


def run_session(args):
    topic = os.getenv('PMS_PRICE_HISTORY_TOPIC', 'price-decision-events.v1')
    name = os.getenv('PMS_PRICE_HISTORY_CONSUMER', 'pms-price-history-bronze-v1')
    bootstrap = os.getenv('PMS_KAFKA_BOOTSTRAP', 'kafka:29092')
    bucket = os.getenv('PMS_HISTORY_BRONZE_BUCKET', '')
    prefix = os.getenv('PMS_HISTORY_BRONZE_PREFIX', 'warehouse/bronze/price-decisions').strip('/')
    region = os.getenv('PMS_HISTORY_REGION', os.getenv('AWS_REGION', 'eu-west-1'))
    batch_size = int(os.getenv('PMS_HISTORY_BATCH_SIZE', '1500'))
    flush_seconds = float(os.getenv('PMS_HISTORY_FLUSH_SECONDS', '5'))
    allow_retained_start = os.getenv('PMS_HISTORY_ALLOW_RETAINED_START', '').lower() == 'true'
    if not bucket:
        raise ValueError('PMS_HISTORY_BRONZE_BUCKET is required')
    if not prefix or prefix.startswith('/'):
        raise ValueError('PMS_HISTORY_BRONZE_PREFIX must be a non-empty relative S3 prefix')
    if not 1 <= batch_size <= 5000 or not 1 <= flush_seconds <= 300:
        raise ValueError('History batch size or flush interval is outside the configured limits')

    uri = os.getenv('PMS_ICEBERG_CATALOG_URL', '')
    if urlparse(uri).scheme != 'postgresql+psycopg':
        raise ValueError('PMS_ICEBERG_CATALOG_URL must use postgresql+psycopg')
    conn = consumer = s3 = None
    try:
        conn = psycopg.connect(postgres_uri(), autocommit=True, connect_timeout=5,
                               keepalives=1, keepalives_idle=10, keepalives_interval=5,
                               keepalives_count=2, tcp_user_timeout=15000)
        if not args.check:
            with conn.cursor() as cur:
                cur.execute('SELECT pg_try_advisory_lock(hashtextextended(%s, 0))', (f'pms-history:{name}:{topic}',))
                if not cur.fetchone()[0]:
                    raise RuntimeError('Another writer already owns this history consumer and topic')

        socket_options = list(KafkaConsumer.DEFAULT_CONFIG['socket_options'])
        socket_options.append((socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1))
        if hasattr(socket, 'TCP_USER_TIMEOUT'):
            socket_options.append((socket.IPPROTO_TCP, socket.TCP_USER_TIMEOUT, 15000))
        consumer = KafkaConsumer(
            bootstrap_servers=bootstrap, group_id=None, enable_auto_commit=False,
            auto_offset_reset='none', api_version_auto_timeout_ms=10000,
            request_timeout_ms=15000, socket_options=socket_options,
        )
        deadline = time.monotonic() + 60
        partitions = None
        while time.monotonic() < deadline:
            partitions = consumer.partitions_for_topic(topic)
            if partitions:
                break
            time.sleep(1)
        if not partitions:
            raise KafkaTimeoutError('History topic metadata unavailable; retry session')
        if partitions != {0}:
            raise RuntimeError('The demo Bronze writer requires exactly partition 0')
        partition = TopicPartition(topic, 0)
        consumer.assign([partition])
        beginning = consumer.beginning_offsets([partition])[partition]
        end = consumer.end_offsets([partition])[partition]
        next_offset = validate_offset(
            read_progress(conn, name, topic, 0), beginning, end, allow_retained_start
        )
        consumer.seek(partition, next_offset)
        if args.check:
            print(f'Kafka Bronze readiness OK: topic={topic} partition=0 next_offset={next_offset}')
            return

        s3 = RecoveringS3(region)
        LOG.info('Bronze consumer ready; topic=%s partition=0 next_offset=%s batch_size=%s bucket=%s prefix=%s',
                 topic, next_offset, batch_size, bucket, prefix)
        batch = []
        opened_at = None
        last_db_check = time.monotonic()
        while True:
            if time.monotonic() - last_db_check >= 10:
                with conn.cursor() as cur:
                    cur.execute('SELECT 1')
                last_db_check = time.monotonic()
            messages = consumer.poll(timeout_ms=1000, max_records=max(1, batch_size - len(batch)))
            for records in messages.values():
                if records and opened_at is None:
                    opened_at = time.monotonic()
                batch.extend(records)
            if not batch or (len(batch) < batch_size and time.monotonic() - opened_at < flush_seconds):
                continue

            with conn.cursor() as cur:
                cur.execute('SELECT 1')
            loaded_at = datetime.now(timezone.utc)
            started = time.monotonic()
            object_count, stored_bytes = write_batch(
                s3, bucket, prefix, topic, 0, batch, loaded_at
            )
            next_offset = max(message.offset for message in batch) + 1
            save_progress(conn, name, topic, 0, next_offset)
            LOG.info(
                'Bronze batch persisted; records=%s objects=%s compressed_bytes=%s next_offset=%s write_ms=%s',
                len(batch), object_count, stored_bytes, next_offset,
                int((time.monotonic() - started) * 1000),
            )
            batch = []
            opened_at = None
    finally:
        if s3 is not None:
            s3.close()
        if consumer is not None:
            consumer.close()
        if conn is not None:
            conn.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--check', action='store_true', help='Check Kafka and PostgreSQL without writing to S3')
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    if args.check:
        run_session(args)
    else:
        supervise(lambda: run_session(args))


if __name__ == '__main__':
    main()
