"""Apply the strategy trigger inside the platform image; keep the graph intact."""
from pathlib import Path

ROOT = Path('/app/streaming/flink-jobs/src/flink_jobs')


def patch(name, replacements):
    path = ROOT/name
    source = path.read_text()
    for old, new in replacements:
        if source.count(old) != 1:
            raise SystemExit(f'Unexpected upstream anchor in {name}: {old[:80]!r}')
        source = source.replace(old, new, 1)
    compile(source, str(path), 'exec')
    path.write_text(source)


patch('stage_cost_enrichment.py', [
    ('                strategy_state.put(value.apartment_id, value.to_pricing_strategy())',
     '                strategy_state.put(value.apartment_id, value.to_pricing_strategy())\n'
     '                # A configuration trigger, never a manufactured payment.\n'
     '                return (value,)'),
])
patch('stage_booking_enrichment.py', [
    ('from flink_jobs.models import BookingRow, CostAggregate',
     'from flink_jobs.models import BookingRow, CostAggregate, PricingStrategyRow'),
    ('    def process_element1(self, value: CostAggregate, ctx):',
     '    def process_element1(self, value: CostAggregate | PricingStrategyRow, ctx):'),
    ('from flink_jobs.occupancy import avg_guests, booking_count, occupied_nights',
     'from flink_jobs.occupancy import avg_guests, booking_count, occupied_nights\n'
     'from flink_jobs.strategy_recalculation import StrategyTrigger'),
    ('        self.bookings = runtime_context.get_map_state(BOOKINGS_STATE_DESCRIPTOR)',
     '        self.strategy_trigger = StrategyTrigger(runtime_context)\n'
     '        self.bookings = runtime_context.get_map_state(BOOKINGS_STATE_DESCRIPTOR)'),
    ('        self.latest_cost_aggregate.update(value)\n        yield self._recompute(value)',
     '        value = self.strategy_trigger.resolve(value, self.latest_cost_aggregate.value())\n'
     '        if value is None:\n'
     '            return\n'
     '        self.latest_cost_aggregate.update(value)\n        yield self._recompute(value)'),
])
patch('stage_price_decision.py', [
    ('        self.apartments.put(value.apartment_id, value)\n'
     '        deadline_millis = next_deadline_millis(datetime.now(UTC))',
     '        self.apartments.put(value.apartment_id, value)\n'
     '        # A strategy update must not renew the age of financial inputs.\n'
     '        deadline_millis = next_deadline_millis(value.updated_at)'),
    ('from flink_jobs.staleness import is_safe_to_overwrite',
     'from flink_jobs.staleness import is_safe_to_overwrite\n'
     'from flink_jobs.strategy_recalculation import fresh_market'),
    ('        existing = self.apartments.get(value.apartment_id)\n',
     '        existing = self.apartments.get(value.apartment_id)\n'
     '        if existing and value.pricing_strategy_version < existing.pricing_strategy_version:\n'
     '            return\n'),
    ('            if night.blended is None:\n',
     '            if night.blended is None or not fresh_market(night.blended.collected_at):\n'),
])
