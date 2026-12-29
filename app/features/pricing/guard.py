from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import os


def price_matches_current_settings(item, current_strategy_version, current_override):
    """Hide recommendations known to use an obsolete strategy or override.

    This is a demo guard, not proof that all cost, booking and market inputs are fresh.
    """
    calculation = item.get('calculation') or {}
    try:
        now = datetime.now(timezone.utc)
        max_age = int(os.getenv('PMS_PRICE_MAX_AGE_SECONDS', '300'))
        for timestamp in (item['decided_at'], item['market_inputs']['collected_at']):
            age = (now - datetime.fromisoformat(timestamp.replace('Z', '+00:00'))).total_seconds()
            if age < -30 or age > max_age:
                return False
    except (KeyError, ValueError, TypeError, OverflowError):
        return False
    if current_strategy_version is None or calculation.get('pricing_strategy_version') != current_strategy_version:
        return False
    # The upstream floor formula divides by (1 - percentage costs - target
    # margin). A non-positive denominator cannot produce a safe floor.
    # This display guard does not replace input validation or engine fixes.
    try:
        rate = Decimal(str(item['cost_inputs']['p']))
        margin = Decimal(str(calculation['target_margin']))
        floor = Decimal(str(calculation['profitable_floor_eur']))
        suggested = Decimal(str(item['output']['suggested_price_eur']))
        if not all(x.is_finite() for x in (rate, margin, floor, suggested)):
            return False
        if min(rate, margin, floor, suggested) < 0 or rate + margin >= 1:
            return False
        if not calculation.get('manual_override') and suggested < floor:
            return False
    except (KeyError, ValueError, TypeError, InvalidOperation):
        return False
    applied = calculation.get('manual_override')
    if current_override is None:
        return applied is None
    if not applied:
        return False
    try:
        return (Decimal(str(applied['override_price_eur'])) == current_override['override_price_eur']
                and suggested == current_override['override_price_eur']
                and applied['reason'] == current_override['reason']
                and applied['authorized_by'] == current_override['authorized_by']
                and datetime.fromisoformat(applied['valid_until'].replace('Z', '+00:00')) == current_override['valid_until'])
    except (KeyError, ValueError, TypeError, InvalidOperation):
        return False
