"""Offline coordinator recovery probe: two installed-source directories, no sockets."""
import argparse
import ast
import logging
from pathlib import Path
import time
from types import MethodType, SimpleNamespace
from unittest.mock import MagicMock, Mock

from kafka.coordinator.base import MemberState
from kafka.coordinator.heartbeat import Heartbeat
from kafka.util import Timer


def methods(path, class_name, names):
    tree = ast.parse(path.read_text())
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == class_name)
    selected = [n for n in cls.body if isinstance(n, ast.FunctionDef) and n.name in names]
    namespace = {'MemberState': MemberState, 'Timer': Timer,
                 'heartbeat_log': logging.getLogger('offline'), 'log': logging.getLogger('offline')}
    exec(compile(ast.fix_missing_locations(ast.Module(body=selected, type_ignores=[])),
                 str(path), 'exec'), namespace)
    return {name: namespace[name] for name in names}


def probe(root):
    path = root/'coordinator/base.py'
    coordinator = SimpleNamespace(coordinator_id='coordinator-1',
        config={'retry_backoff_ms': 100}, _lock=MagicMock(), state=MemberState.STABLE)
    connected = {'value': False}
    client = Mock()
    client.connected.side_effect = lambda node: connected['value']
    client.is_disconnected.side_effect = lambda node: not connected['value']
    client.connection_delay.return_value = 0
    client.maybe_connect.side_effect = lambda node: connected.update(value=True)
    coordinator._client = client
    coordinator.heartbeat = Heartbeat()
    coordinator.heartbeat.last_reset = time.time() - 60
    coordinator.heartbeat.last_send = time.time() - 60
    selected = methods(path, 'BaseCoordinator', {'coordinator', 'coordinator_unknown',
        'connected', 'ensure_coordinator_ready', 'time_to_next_heartbeat'})
    for name, function in selected.items():
        setattr(coordinator, name, MethodType(function, coordinator))
    # Known coordinator + closed socket after reconnect backoff has elapsed.
    known = not coordinator.coordinator_unknown()
    ready = coordinator.ensure_coordinator_ready(timeout_ms=30)
    deadline_before = coordinator.time_to_next_heartbeat()
    thread = SimpleNamespace(coordinator=coordinator, enabled=True)
    once = methods(path, 'HeartbeatThread', {'_run_once'})['_run_once']
    once(thread)
    print(f'{root}: known={known}, ensure_ready={ready}, heartbeat_due_seconds={deadline_before}, '
          f'reconnect_requests={client.maybe_connect.call_count}, connected_after_mock={connected["value"]}')
    if client.maybe_connect.call_count == 0:
        ConsumerPoll = methods(root/'consumer/group.py', 'KafkaConsumer', {'poll', '_poll_once'})
        count = {'calls': 0}
        def poll_client(**kwargs):
            count['calls'] += 1
        coordinator.poll = lambda **kwargs: True
        coordinator.time_to_next_poll = coordinator.time_to_next_heartbeat
        coordinator.need_rejoin = lambda: False
        consumer = SimpleNamespace(_closed=False, config={'max_poll_records': 250, 'retry_backoff_ms': 100},
            _coordinator=coordinator, _update_fetch_positions=lambda **k: True,
            _fetcher=SimpleNamespace(fetched_records=lambda *a, **k: ({}, False), send_fetches=lambda: []),
            _client=SimpleNamespace(poll=poll_client))
        consumer._poll_once = MethodType(ConsumerPoll['_poll_once'], consumer)
        cpu = time.process_time()
        wall = time.perf_counter()
        ConsumerPoll['poll'](consumer, timeout_ms=30)
        print(f'conditional consumer follow-on: calls={count["calls"]}, '
              f'wall_ms={(time.perf_counter()-wall)*1000:.2f}, cpu_ms={(time.process_time()-cpu)*1000:.2f}')
    client.poll.assert_called_with(timeout_ms=0)
    # No real thread starts or network operations occur; locks/waits are mocks.


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('source', type=Path, nargs='+', help='Path to each kafka package snapshot')
    for source in parser.parse_args().source:
        probe(source)


if __name__ == '__main__':
    main()
