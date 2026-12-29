"""Demo-only Kafka transport for the upstream synthetic market generator.

This bypasses LocalStack Kinesis; it is not an implementation of Kinesis or a
production replacement for the source repository's Kinesis-to-Kafka bridge.
The current demo apartments are in Spain. We cover the local current night plus
30 future nights, using the upstream event builders and publish semantics.
"""
from datetime import datetime, timedelta, timezone
import os
import random
import time
from zoneinfo import ZoneInfo

from kafka import KafkaProducer
from market_ingestor.events import build_channel_market_price_events, build_market_price_event
from market_ingestor.kinesis import partition_key, publish_batch
from market_ingestor.segments import SEGMENTS
from market_ingestor.settings import MarketIngestorSettings

DEMO_TIMEZONE = ZoneInfo('Europe/Madrid')


def market_date(now, tick, future_nights):
    if now.tzinfo is None or future_nights < 1:
        raise ValueError('An aware timestamp and a positive forecast horizon are required')
    return now.astimezone(DEMO_TIMEZONE).date() + timedelta(days=tick % (future_nights + 1))


def run_demo_tick(client, settings, rng, tick, now=None):
    now = now or datetime.now(timezone.utc)
    target_date = market_date(now, tick, settings.forecast_days)
    records = []
    for segment in SEGMENTS:
        events = [build_market_price_event(segment, target_date, rng, now)]
        events.extend(build_channel_market_price_events(segment, target_date, rng, now))
        records.extend({'Data': event.model_dump_json().encode('utf-8'),
                        'PartitionKey': partition_key(segment)} for event in events)
    publish_batch(client, settings.kinesis_stream_name, records,
                  settings.publish_max_retries, settings.publish_backoff_base_seconds)
    return target_date


class KafkaMarketSink:
    def __init__(self):
        self.producer = KafkaProducer(bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP', 'kafka:29092'),
                                      acks='all', retries=3)

    def put_records(self, *, StreamName, Records):
        futures = [self.producer.send('market-price-bridge.v1', value=r['Data'],
                                     key=r['PartitionKey'].encode('utf-8')) for r in Records]
        for future in futures:
            future.get(timeout=30)
        return {'Records': [{} for _ in Records]}


def main():
    tick_interval = int(os.getenv('MARKET_SIMULATOR_TICK_INTERVAL_SECONDS', '8'))
    if tick_interval < 1:
        raise ValueError('MARKET_SIMULATOR_TICK_INTERVAL_SECONDS must be positive')
    settings = MarketIngestorSettings(tick_interval_seconds=tick_interval, forecast_days=30)
    sink = KafkaMarketSink()
    rng = random.Random()
    tick = 0
    while True:
        target = run_demo_tick(sink, settings, rng, tick)
        print(f'Published synthetic market date {target} ({tick % (settings.forecast_days + 1)}/{settings.forecast_days} days ahead)', flush=True)
        tick += 1
        time.sleep(settings.tick_interval_seconds)


if __name__ == '__main__':
    main()
