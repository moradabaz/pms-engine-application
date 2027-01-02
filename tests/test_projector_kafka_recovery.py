"""Offline projector regressions: no threads, sockets, broker or database."""
from pathlib import Path
import socket
import sys
from types import MethodType, SimpleNamespace
import unittest
from unittest.mock import MagicMock, Mock, patch

import kafka
from kafka.coordinator.base import BaseCoordinator, HeartbeatThread, MemberState
from kafka.coordinator.heartbeat import Heartbeat

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import project_price_history as projector


class CoordinatorRecoveryTests(unittest.TestCase):
    def setUp(self):
        network = patch.object(socket, 'socket', side_effect=AssertionError('Network forbidden'))
        network.start()
        self.addCleanup(network.stop)
        clock = patch('kafka.coordinator.heartbeat.time.time', return_value=1000)
        clock.start()
        self.addCleanup(clock.stop)
        self.connected = False
        self.client = MagicMock()
        self.client.is_disconnected.side_effect = lambda node: not self.connected
        self.client.connected.side_effect = lambda node: self.connected
        self.client.connection_delay.return_value = 0
        self.coordinator = SimpleNamespace(group_id='offline-projector', coordinator_id='coordinator-1',
            config={'retry_backoff_ms': 100}, _client=self.client, _lock=MagicMock(),
            state=MemberState.STABLE, heartbeat=Heartbeat(), _generation=None,
            _send_heartbeat_request=Mock())
        for name in ('coordinator', 'coordinator_unknown', 'connected', 'time_to_next_heartbeat'):
            setattr(self.coordinator, name, MethodType(getattr(BaseCoordinator, name), self.coordinator))
        self.coordinator.heartbeat.last_reset = 997
        self.coordinator.heartbeat.last_send = 997
        self.coordinator.heartbeat.last_receive = 1000
        self.coordinator.heartbeat.last_poll = 1000
        self.thread = HeartbeatThread(self.coordinator)
        self.thread.enabled = True

    def test_disconnected_known_coordinator_requests_reconnect_with_wait(self):
        self.thread._run_once()
        self.client.maybe_connect.assert_called_once_with('coordinator-1')
        self.coordinator._lock.wait.assert_called_once_with(0.1)
        self.coordinator._send_heartbeat_request.assert_not_called()
        self.assertFalse(self.thread.is_alive())

    def test_heartbeat_wait_resumes_after_simulated_connection_recovery(self):
        self.thread._run_once()
        self.client.maybe_connect.assert_called_once()
        self.connected = True  # Simulate completion, not a real socket connection.
        self.thread._run_once()
        self.coordinator._send_heartbeat_request.assert_called_once()
        self.assertEqual(self.coordinator.time_to_next_heartbeat(), 3)
        self.coordinator._lock.wait.reset_mock()
        self.thread._run_once()
        self.coordinator._lock.wait.assert_called_once_with(3)
        self.assertEqual(self.coordinator._send_heartbeat_request.call_count, 1)

    def test_healthy_idle_coordinator_waits_without_reconnect(self):
        self.connected = True
        self.coordinator.heartbeat.sent_heartbeat()
        self.thread._run_once()
        self.client.maybe_connect.assert_not_called()
        self.coordinator._lock.wait.assert_called_once_with(3)

    def test_projector_client_pin_matches_tested_version(self):
        self.assertEqual(kafka.__version__, '2.2.17')
        source = (Path(__file__).resolve().parents[1]/'Dockerfile').read_text()
        self.assertIn("'kafka-python==2.2.17'", source.split('FROM platform AS projector')[1])


class ProjectionSafetyTests(unittest.TestCase):
    def setUp(self):
        self.consumer, self.conn = MagicMock(), MagicMock()
        self.events = []
        self.conn.cursor.return_value.__enter__.return_value.executemany.side_effect = (
            lambda *a: self.events.append('insert'))
        self.conn.transaction.return_value.__exit__.side_effect = (
            lambda *a: self.events.append('db_transaction_exit') or False)
        self.consumer.commit.side_effect = lambda: self.events.append('kafka_commit')
        self.consumer.poll.side_effect = [{0: [SimpleNamespace(value=b'{}')]}, KeyboardInterrupt()]
        for context in (
            patch.object(socket, 'socket', side_effect=AssertionError('Network forbidden')),
            patch.dict(projector.os.environ, {'DATABASE_URL': 'postgresql://offline/unused'}),
            patch.object(projector, 'KafkaConsumer', return_value=self.consumer),
            patch.object(projector.psycopg, 'connect', return_value=self.conn),
            patch.object(projector, 'row_from_event', return_value=('decision', 'apartment', None, None, 100)),
            patch.object(projector.time, 'sleep'),
            patch.object(projector.LOG, 'exception'),
        ):
            context.start()
            self.addCleanup(context.stop)

    def test_offsets_commit_only_after_database_transaction_exits(self):
        with self.assertRaises(KeyboardInterrupt):
            projector.main()
        self.assertEqual(self.events, ['insert', 'db_transaction_exit', 'kafka_commit'])
        self.consumer.close.assert_called_once()
        self.conn.close.assert_called_once()

    def test_database_failure_does_not_commit_kafka_offsets(self):
        self.conn.cursor.return_value.__enter__.return_value.executemany.side_effect = RuntimeError('DB lost')
        with self.assertRaisesRegex(RuntimeError, 'DB lost'):
            projector.main()
        self.consumer.commit.assert_not_called()
        self.conn.rollback.assert_called_once()
        self.consumer.close.assert_called_once()

    def test_commit_failure_exits_after_database_write_and_closes(self):
        self.consumer.commit.side_effect = RuntimeError('Commit response lost')
        with self.assertRaisesRegex(RuntimeError, 'Commit response lost'):
            projector.main()
        self.assertEqual(self.events, ['insert', 'db_transaction_exit'])
        self.consumer.close.assert_called_once()
        self.conn.close.assert_called_once()

    def test_empty_polls_do_not_query_database_or_commit(self):
        self.consumer.poll.side_effect = [{}, KeyboardInterrupt()]
        with self.assertRaises(KeyboardInterrupt):
            projector.main()
        self.conn.transaction.assert_not_called()
        self.conn.cursor.assert_not_called()
        self.consumer.commit.assert_not_called()


if __name__ == '__main__':
    unittest.main()
