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
from market_ingestor.segments import SEGMENTS, Segment
from market_ingestor.settings import MarketIngestorSettings

DEMO_TIMEZONE = ZoneInfo('Europe/Madrid')

# Two representative apartments per city are APT-001/002 (Barcelona,
# Eixample, one-bedroom apartment) and APT-016/017 (Madrid, Centro,
# one-bedroom apartment). Market events are keyed by segment, not apartment,
# so every apartment in these two segments receives the normal cadence.
NORMAL_SEGMENT_KEYS: set[str] = {
    'Barcelona|Eixample|apartment|1',
    'Madrid|Centro|apartment|1',
}


def segment_key(segment: Segment) -> str:
    return f'{segment.city}|{segment.neighborhood}|{segment.property_type}|{segment.bedrooms}'


def market_date(now, tick, future_nights):
    if now.tzinfo is None or future_nights < 1:
        raise ValueError('An aware timestamp and a positive forecast horizon are required')
    return now.astimezone(DEMO_TIMEZONE).date() + timedelta(days=tick % (future_nights + 1))


def run_demo_tick(client, settings, rng, tick, now=None,
                  normal_segment_keys=None, slow_every_ticks=5):
    now = now or datetime.now(timezone.utc)
    target_date = market_date(now, tick, settings.forecast_days)
    records = []
    normal_segment_keys = (
        NORMAL_SEGMENT_KEYS
        if normal_segment_keys is None
        else normal_segment_keys
    )
    if slow_every_ticks < 1:
        raise ValueError('slow_every_ticks must be positive')
    for segment in SEGMENTS:
        if segment_key(segment) not in normal_segment_keys and tick % slow_every_ticks != 0:
            continue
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
    slow_every_ticks = int(os.getenv('MARKET_SIMULATOR_SLOW_EVERY_TICKS', '5'))
    if slow_every_ticks < 1:
        raise ValueError('MARKET_SIMULATOR_SLOW_EVERY_TICKS must be positive')
    settings = MarketIngestorSettings(tick_interval_seconds=tick_interval, forecast_days=30)
    sink = KafkaMarketSink()
    rng = random.Random()
    tick = 0
    while True:
        target = run_demo_tick(sink, settings, rng, tick,
                               slow_every_ticks=slow_every_ticks)
        normal_count = sum(
            segment_key(segment) in NORMAL_SEGMENT_KEYS for segment in SEGMENTS
        )
        due_slow_count = (
            len(SEGMENTS) - normal_count
            if tick % slow_every_ticks == 0
            else 0
        )
        print(f'Published synthetic market date {target} '
              f'({tick % (settings.forecast_days + 1)}/{settings.forecast_days} days ahead); '
              f'normal_segments={normal_count}; slow_segments={due_slow_count}; '
              f'tick={tick}; slow_every_ticks={slow_every_ticks}', flush=True)
        tick += 1
        time.sleep(settings.tick_interval_seconds)


if __name__ == '__main__':
    main()
