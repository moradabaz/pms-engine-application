"""Direct strategy-only acceptance; never changes costs or refreshes them."""
import json
from pathlib import Path
import time
from strategy_probe_support import (
    ROOT, MIRROR, NIGHT, await_version, cost_checksum, original_strategy,
    post_strategy, prices, run, source_ends, wait_strategy_checkpoint, wait_market_checkpoint, warm_market,
)


def main():
    original = original_strategy()
    ledger = cost_checksum()
    result = {'status': 'FAIL', 'original_version': original['version'], 'original_parameters': original}
    primary_error = None
    cleanup_error = None
    changed = False
    try:
        warm_market()  # BEFORE the strategy-only observation, never during it.
        wait_market_checkpoint()  # Persisted barrier: no warm-up records remain in flight.
        baseline = await_version(original['version'])
        other = prices().get(f'APT-002|{NIGHT}')
        assert other, 'Control apartment lacks a current price'
        ends = source_ends()
        started = time.monotonic()
        saved = post_strategy(float(original['target_margin'])+0.01, original['competitiveness_discount'])
        changed = True
        version = saved['version']
        decision = await_version(version)
        result.update(new_version=version, update_to_price_seconds=round(time.monotonic()-started, 3))
        assert result['update_to_price_seconds'] <= 30
        assert decision['market_inputs']['collected_at'] == baseline['market_inputs']['collected_at']
        assert decision['cost_inputs'] == baseline['cost_inputs']
        assert decision['decision_id'] != baseline['decision_id']
        assert source_ends() == ends, 'A cost/market/booking event confounded strategy-only recalculation'
        assert cost_checksum() == ledger
        control = prices()[f'APT-002|{NIGHT}']
        result['control_ids'] = [other['decision_id'], control['decision_id']]
        assert control['decision_id'] == other['decision_id']
        result['without_cost_or_market_events'] = True
        result['financial_rows_and_inputs_unchanged'] = True
        result['control_apartment_unchanged'] = True
        run(['docker', 'cp', str(ROOT/'tests/probes/replay_strategy_versions.py'), MIRROR+':/tmp/replay_strategy_versions.py'])
        replay = json.loads(run(['docker', 'exec', MIRROR, '/app/.venv/bin/python',
                                '/tmp/replay_strategy_versions.py', str(version), str(original['version'])]))
        wait_strategy_checkpoint(replay['next_offset'])
        current = await_version(version)
        assert current['decision_id'] == decision['decision_id'], 'Duplicate/old strategy unexpectedly emitted a new decision'
        assert source_ends() == ends
        result['duplicate_and_older_versions_ignored'] = True
        result['status'] = 'PASS'
    except BaseException as exc:
        primary_error = exc
        result['error'] = type(exc).__name__+': '+str(exc)
        raise
    finally:
        try:
            if changed:
                started = time.monotonic()
                restored = post_strategy(original['target_margin'], original['competitiveness_discount'])
                decision = await_version(restored['version'])
                result['restored_version'] = restored['version']
                result['restore_to_price_seconds'] = round(time.monotonic()-started, 3)
                assert result['restore_to_price_seconds'] <= 30
            result['payment_rows_unchanged_at_exit'] = cost_checksum() == ledger
        except Exception as exc:
            cleanup_error = exc
            result['status'] = 'FAIL'
            result['cleanup_error'] = type(exc).__name__+': '+str(exc)
            result['pending_restore'] = original
        path = ROOT/'docs/reports/evidence/2027-01-02-strategy-trigger'
        path.mkdir(parents=True, exist_ok=True)
        (path/f'live_acceptance_from_v{original["version"]}.json').write_text(json.dumps(result, indent=2)+'\n')
        print(json.dumps(result, sort_keys=True), flush=True)
        if cleanup_error is not None and primary_error is None:
            raise cleanup_error
    assert result['payment_rows_unchanged_at_exit']
    print('PASS: direct strategy trigger, <=30s, version fencing and unchanged costs/market', flush=True)


if __name__ == '__main__':
    main()
