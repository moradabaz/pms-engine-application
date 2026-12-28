"""Demo-only Kafka transport for the upstream synthetic market generator.

This bypasses LocalStack Kinesis; it is not an implementation of Kinesis or a
production replacement for the source repository's Kinesis-to-Kafka bridge.
"""
import os
import random
import time

from kafka import KafkaProducer
from market_ingestor.main import run_tick
from market_ingestor.settings import MarketIngestorSettings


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
    settings = MarketIngestorSettings(tick_interval_seconds=5, forecast_days=30)
    sink = KafkaMarketSink()
    rng = random.Random()
    tick = 0
    while True:
        run_tick(sink, settings, rng, tick)
        print(f'Published synthetic market date {tick % settings.forecast_days + 1}/{settings.forecast_days}', flush=True)
        tick += 1
        time.sleep(settings.tick_interval_seconds)


if __name__ == '__main__':
    main()
