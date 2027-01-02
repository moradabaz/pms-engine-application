"""Versioned per-apartment strategy triggers; financial facts stay immutable."""
from dataclasses import replace
from datetime import UTC, datetime
import os

from pyflink.common.typeinfo import Types
from pyflink.datastream.state import ValueStateDescriptor
from flink_jobs.models import PricingStrategy, PricingStrategyRow
from flink_jobs.watchdog import FRESHNESS_THRESHOLD_MS

STRATEGY_STATE = ValueStateDescriptor('manager-pricing-strategy', Types.PICKLED_BYTE_ARRAY())


def as_strategy(cost):
    return PricingStrategy(version=cost.pricing_strategy_version,
                           target_margin=cost.target_margin,
                           competitiveness_discount=cost.competitiveness_discount)


def apply_strategy(cost, strategy):
    """Change parameters only: retain all amounts, billing dates and updated_at."""
    if cost.pricing_strategy_version >= strategy.version:
        return cost
    return replace(cost, pricing_strategy_version=strategy.version,
                   target_margin=strategy.target_margin,
                   competitiveness_discount=strategy.competitiveness_discount)


def fresh_market(collected_at):
    age = (datetime.now(UTC) - collected_at).total_seconds()
    return -30 <= age <= int(os.getenv('PMS_PRICE_MAX_AGE_SECONDS', '300'))


class StrategyTrigger:
    def __init__(self, runtime_context):
        self.state = runtime_context.get_state(STRATEGY_STATE)

    def resolve(self, value, cached):
        current = self.state.value()
        if cached is not None and (current is None or cached.pricing_strategy_version > current.version):
            current = as_strategy(cached)
        if isinstance(value, PricingStrategyRow):
            if current is not None and value.version <= current.version:
                return None
            current = value.to_pricing_strategy()
            self.state.update(current)
            if cached is None:
                return None
            age_ms = (datetime.now(UTC) - cached.updated_at).total_seconds() * 1000
            if not -30000 <= age_ms <= FRESHNESS_THRESHOLD_MS:
                return None
            return apply_strategy(cached, current)
        if current is None or value.pricing_strategy_version > current.version:
            current = as_strategy(value)
        self.state.update(current)
        return apply_strategy(value, current)
