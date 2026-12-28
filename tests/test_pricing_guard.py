"""Check that stale strategy and override decisions are not presented as current."""
from datetime import datetime, timezone
from decimal import Decimal
from app.main import price_matches_current_settings


now = datetime.now(timezone.utc).isoformat()
decision = {'calculation': {'pricing_strategy_version': 2, 'manual_override': None},
            'decided_at': now, 'market_inputs': {'collected_at': now}}
assert price_matches_current_settings(decision, 2, None)
assert not price_matches_current_settings(decision, 3, None)
assert not price_matches_current_settings(decision, None, None)
assert not price_matches_current_settings({**decision, 'decided_at': '2000-01-01T00:00:00Z'}, 2, None)
assert not price_matches_current_settings({**decision, 'market_inputs': {'collected_at': '2000-01-01T00:00:00Z'}}, 2, None)
override = {'override_price_eur': Decimal('20.00'), 'reason': 'Manager request',
            'authorized_by': 'Manager', 'valid_until': datetime(2099, 1, 1, tzinfo=timezone.utc)}
assert not price_matches_current_settings(decision, 2, override)
decision['calculation']['manual_override'] = {**override, 'valid_until': '2099-01-01T00:00:00Z'}
assert price_matches_current_settings(decision, 2, override)
assert not price_matches_current_settings(decision, 2, None)
assert not price_matches_current_settings(decision, 2, {**override, 'override_price_eur': Decimal('21')})
print('OK: stale strategies and manual overrides are withheld')
