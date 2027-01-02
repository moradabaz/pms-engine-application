"""Offline real-operator tests; run in the patched platform Flink image."""
from dataclasses import asdict, replace
from datetime import UTC, datetime, timedelta
import pickle

from fakes import FakeMultiState, FakeRuntimeContext
from flink_jobs.models import PricingStrategyRow
from flink_jobs.stage_booking_enrichment import BookingEnrichmentFunction
from flink_jobs.stage_cost_enrichment import CostEnrichmentFunction
from test_stage_booking_enrichment import _cost, _booking
from test_stage_price_decision import _make_function, _market


def row(version=2, apartment='BCN-001'):
    return PricingStrategyRow(apartment, version, 0.12, 0.03)


def booking_stage(runtime=None):
    runtime = runtime or FakeRuntimeContext()
    function = BookingEnrichmentFunction()
    function.open(runtime)
    return function, runtime


def test_broadcast_emits_only_increasing_versions():
    function, context = CostEnrichmentFunction(), FakeMultiState()
    assert tuple(function.process_broadcast_element(row(), context)) == (row(),)
    assert function.process_broadcast_element(row(), context) is None
    assert function.process_broadcast_element(row(1), context) is None
    assert tuple(function.process_broadcast_element(row(3), context)) == (row(3),)


def test_trigger_preserves_all_financial_fields_and_timestamp():
    function, _ = booking_stage()
    original = _cost()
    list(function.process_element1(original, None))
    updated, = function.process_element1(row(), None)
    before, after = asdict(original), asdict(updated)
    # Occupancy enrichment has always been recomputed by this stage.
    for key in ('target_margin', 'competitiveness_discount', 'pricing_strategy_version'):
        before.pop(key); after.pop(key)
    assert before == after
    assert updated.pricing_strategy_version == 2
    assert updated.target_margin == 0.12
    assert updated.competitiveness_discount == 0.03
    assert updated.updated_at == original.updated_at


def test_missing_cost_retains_strategy_without_inventing_aggregate():
    function, _ = booking_stage()
    assert list(function.process_element1(row(3), None)) == []
    result, = function.process_element1(_cost(), None)
    assert result.pricing_strategy_version == 3


def test_duplicate_old_strategy_and_later_cost_cannot_regress_version():
    function, _ = booking_stage()
    list(function.process_element1(_cost(), None))
    list(function.process_element1(row(4), None))
    assert list(function.process_element1(row(4), None)) == []
    assert list(function.process_element1(row(2), None)) == []
    changed_cost = replace(_cost(), variable_cost_eur=125)
    result, = function.process_element1(changed_cost, None)
    assert result.pricing_strategy_version == 4
    assert result.variable_cost_eur == 125


def test_stale_cost_stays_pending_until_current_cost_arrives():
    function, _ = booking_stage()
    old = replace(_cost(), updated_at=datetime.now(UTC)-timedelta(hours=49))
    list(function.process_element1(old, None))
    assert list(function.process_element1(row(3), None)) == []
    result, = function.process_element1(_cost(), None)
    assert result.pricing_strategy_version == 3


def test_restored_operator_state_keeps_version_fence():
    function, runtime = booking_stage()
    list(function.process_element1(_cost(), None))
    list(function.process_element1(row(4), None))
    restored, _ = booking_stage(pickle.loads(pickle.dumps(runtime)))
    assert list(restored.process_element1(row(2), None)) == []
    updated, = restored.process_element1(row(5), None)
    assert updated.pricing_strategy_version == 5


def test_keyed_apartment_states_are_independent():
    first, _ = booking_stage(); second, _ = booking_stage()
    list(first.process_element1(_cost('A'), None))
    list(second.process_element1(_cost('B'), None))
    result, = first.process_element1(row(4, 'A'), None)
    assert result.apartment_id == 'A'
    booking = replace(_booking('booking', datetime.now(UTC).date(),
        datetime.now(UTC).date()+timedelta(days=2)), apartment_id='B')
    other, = second.process_element2(booking, None)
    assert other.apartment_id == 'B'
    assert other.pricing_strategy_version == 1


def test_strategy_alone_reprices_known_nights_and_retains_market_time():
    enrichment, _ = booking_stage()
    price, ctx = _make_function()
    original, = enrichment.process_element1(_cost(), None)
    list(price.process_element1(original, ctx))
    markets = [_market(days_from_today=7), _market(days_from_today=8)]
    for market in markets:
        list(price.process_element2(market, ctx))
    broadcast = CostEnrichmentFunction().process_broadcast_element(row(3), FakeMultiState())
    results = []
    for trigger in broadcast:
        for cost in enrichment.process_element1(trigger, None):
            results.extend(price.process_element1(cost, ctx))
    assert len(results) == 2
    assert {d.calculation.pricing_strategy_version for d in results} == {3}
    assert {d.market_inputs.collected_at for d in results} == {m.collected_at for m in markets}
    assert enrichment.latest_cost_aggregate.value().updated_at == original.updated_at


def test_stale_or_missing_market_does_not_get_a_strategy_price():
    enrichment, _ = booking_stage(); price, ctx = _make_function()
    original, = enrichment.process_element1(_cost(), None)
    list(price.process_element1(original, ctx))
    cost, = enrichment.process_element1(row(2), None)
    assert list(price.process_element1(cost, ctx)) == []
    list(price.process_element2(_market(collected_at=datetime.now(UTC)-timedelta(minutes=6)), ctx))
    newer, = enrichment.process_element1(row(3), None)
    assert list(price.process_element1(newer, ctx)) == []
    fresh = list(price.process_element2(_market(), ctx))
    assert fresh and fresh[0].calculation.pricing_strategy_version == 3


def test_price_stage_rejects_strategy_regression_even_with_later_timestamp():
    price, ctx = _make_function()
    current = replace(_cost(), pricing_strategy_version=4)
    list(price.process_element1(current, ctx))
    list(price.process_element2(_market(), ctx))
    old = replace(_cost(), pricing_strategy_version=2,
                  updated_at=current.updated_at+timedelta(seconds=1))
    assert list(price.process_element1(old, ctx)) == []
    assert price.apartments.get(old.apartment_id).pricing_strategy_version == 4


def test_strategy_does_not_extend_cost_freshness_deadline():
    from flink_jobs.watchdog import next_deadline_millis
    enrichment, _ = booking_stage(); price, ctx = _make_function()
    original = replace(_cost(), updated_at=datetime.now(UTC)-timedelta(hours=1))
    base, = enrichment.process_element1(original, None)
    list(price.process_element1(base, ctx))
    expected = next_deadline_millis(original.updated_at)
    assert price.apartment_deadlines.get(original.apartment_id) == expected
    newer, = enrichment.process_element1(row(3), None)
    list(price.process_element1(newer, ctx))
    assert price.apartment_deadlines.get(original.apartment_id) == expected


def test_future_market_is_not_repriced_by_strategy():
    enrichment, _ = booking_stage(); price, ctx = _make_function()
    base, = enrichment.process_element1(_cost(), None)
    list(price.process_element1(base, ctx))
    list(price.process_element2(_market(collected_at=datetime.now(UTC)+timedelta(minutes=1)), ctx))
    newer, = enrichment.process_element1(row(3), None)
    assert list(price.process_element1(newer, ctx)) == []
