"""Discount-only live acceptance, with unchanged costs and source market events."""
from decimal import Decimal
import json
import time
from strategy_probe_support import (
    ROOT, NIGHT, await_version, cost_checksum, original_strategy, post_strategy,
    prices, source_ends, wait_market_checkpoint, warm_market,
)


def main():
    original = original_strategy()
    if not prices().get(f'APT-001|{NIGHT}'):
        warm_market()
        wait_market_checkpoint()
    baseline = await_version(original['version'])
    ledger, ends = cost_checksum(), source_ends()
    changed = False
    result = {'status': 'FAIL', 'original_version': original['version']}
    try:
        discount = Decimal(str(original['competitiveness_discount']))+Decimal('0.01')
        start = time.monotonic()
        saved = post_strategy(original['target_margin'], discount)
        changed = True
        decision = await_version(saved['version'])
        result.update(version=saved['version'], seconds=round(time.monotonic()-start, 3))
        assert result['seconds'] <= 30
        assert Decimal(str(decision['calculation']['competitiveness_discount'])) == discount
        assert float(decision['calculation']['target_margin']) == float(original['target_margin'])
        assert decision['cost_inputs'] == baseline['cost_inputs']
        assert decision['market_inputs']['collected_at'] == baseline['market_inputs']['collected_at']
        assert source_ends() == ends
        assert cost_checksum() == ledger
        result['status'] = 'PASS'
    finally:
        try:
            if changed:
                saved = post_strategy(original['target_margin'], original['competitiveness_discount'])
                await_version(saved['version'])
                result['restored_version'] = saved['version']
        except Exception as exc:
            result.update(status='FAIL', pending_restore=original, cleanup_error=str(exc))
            raise
        finally:
            path = ROOT/'docs/reports/evidence/2027-01-02-strategy-trigger/discount_acceptance.json'
            path.write_text(json.dumps(result, indent=2)+'\n')
            print(json.dumps(result), flush=True)
    print('PASS: discount-only change reprices without new costs or market', flush=True)


if __name__ == '__main__':
    main()
