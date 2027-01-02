"""Exercise same-day market coverage and the 30-future-night horizon."""
from datetime import datetime, timezone
import importlib.util
import json
import random
import unittest
from market_ingestor.settings import MarketIngestorSettings
from market_ingestor.segments import SEGMENTS

spec = importlib.util.spec_from_file_location('demo_market', '/scripts/demo_market_to_kafka.py')
market = importlib.util.module_from_spec(spec); spec.loader.exec_module(market)

class Sink:
    def __init__(self): self.records = []
    def put_records(self, *, StreamName, Records):
        self.records.extend(Records)
        return {'Records': [{} for _ in Records]}

class MarketDatesTests(unittest.TestCase):
    def test_span_and_spanish_midnight(self):
        now = datetime(2026, 1, 1, 23, 30, tzinfo=timezone.utc)
        days = [market.market_date(now, tick, 30).isoformat() for tick in range(32)]
        self.assertEqual(days[0], '2026-01-02')
        self.assertEqual(days[1], '2026-01-03')
        self.assertEqual(days[30], '2026-02-01')
        self.assertEqual(days[31], days[0])
        self.assertEqual(len(set(days[:31])), 31)

    def test_today_emits_upstream_segment_and_channel_events(self):
        now = datetime(2026, 7, 1, 22, 30, tzinfo=timezone.utc)
        sink = Sink(); settings = MarketIngestorSettings(forecast_days=30)
        result = market.run_demo_tick(sink, settings, random.Random(7), 0, now)
        self.assertEqual(result.isoformat(), '2026-07-02')
        decoded = [json.loads(row['Data']) for row in sink.records]
        self.assertGreater(len(decoded), len(SEGMENTS))
        self.assertTrue(all(x['target_date'] == '2026-07-02' for x in decoded))
        self.assertEqual(len({r['PartitionKey'] for r in sink.records}), len(SEGMENTS))
        self.assertTrue(any(x['market_context']['platform'] is None for x in decoded))
        self.assertTrue(any(x['market_context']['platform'] is not None for x in decoded))

    def test_normal_segments_run_every_tick_and_remaining_segments_every_fifth_tick(self):
        settings = MarketIngestorSettings(forecast_days=30)
        normal = Sink()
        slow_tick = Sink()
        next_tick = Sink()
        market.run_demo_tick(normal, settings, random.Random(7), 1)
        market.run_demo_tick(slow_tick, settings, random.Random(7), 5)
        market.run_demo_tick(next_tick, settings, random.Random(7), 6)
        normal_keys = {row['PartitionKey'] for row in normal.records}
        slow_keys = {row['PartitionKey'] for row in slow_tick.records}
        next_keys = {row['PartitionKey'] for row in next_tick.records}
        self.assertEqual(normal_keys, market.NORMAL_SEGMENT_KEYS)
        self.assertEqual(slow_keys, {market.segment_key(segment) for segment in SEGMENTS})
        self.assertEqual(next_keys, market.NORMAL_SEGMENT_KEYS)

    def test_control_interval_one_emits_all_segments_each_tick(self):
        sink = Sink()
        settings = MarketIngestorSettings(forecast_days=30)
        market.run_demo_tick(
            sink,
            settings,
            random.Random(7),
            1,
            slow_every_ticks=1,
        )
        keys = {row['PartitionKey'] for row in sink.records}
        self.assertEqual(keys, {market.segment_key(segment) for segment in SEGMENTS})

if __name__ == '__main__': unittest.main()
