"""Verify checkpoint ordering and resource cleanup across session failure."""
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from botocore.exceptions import ClientError
import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'infra/history'))
import bronze_consumer as bronze
from history_recovery import supervise


class SessionRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.env = patch.dict(bronze.os.environ, {
            'PMS_HISTORY_BRONZE_BUCKET': 'test', 'PMS_HISTORY_BATCH_SIZE': '1',
            'PMS_ICEBERG_CATALOG_URL': 'postgresql+psycopg://test/test',
        })
        self.env.start()
        self.addCleanup(self.env.stop)
        self.conn = Mock()
        self.cursor = Mock()
        self.cursor.fetchone.return_value = (True,)
        self.conn.cursor.return_value.__enter__ = Mock(return_value=self.cursor)
        self.conn.cursor.return_value.__exit__ = Mock(return_value=False)
        self.consumer = Mock()
        self.consumer.partitions_for_topic.return_value = {0}
        self.partition = bronze.TopicPartition('price-decision-events.v1', 0)
        self.consumer.beginning_offsets.return_value = {self.partition: 0}
        self.consumer.end_offsets.return_value = {self.partition: 1}
        message = SimpleNamespace(offset=0, timestamp=1798761600000, value=b'{}')
        self.consumer.poll.side_effect = [{self.partition: [message]}, KeyboardInterrupt()]

    def test_unavailable_topic_metadata_retries_and_closes_connections(self):
        self.consumer.partitions_for_topic.return_value = None
        with patch.object(bronze.psycopg, 'connect', return_value=self.conn), \
             patch.object(bronze, 'KafkaConsumer', return_value=self.consumer,
                          DEFAULT_CONFIG={'socket_options': []}), \
             patch.object(bronze.time, 'monotonic', side_effect=[0, 61]):
            with self.assertRaises(bronze.KafkaTimeoutError) as error:
                bronze.run_session(SimpleNamespace(check=False))
        from history_recovery import recoverable
        self.assertTrue(recoverable(error.exception))
        self.conn.close.assert_called_once()
        self.consumer.close.assert_called_once()

    def test_s3_failure_never_commits_checkpoint_and_closes_resources(self):
        writer, save = Mock(), Mock()
        writer.put_object.side_effect = ClientError({'Error': {'Code': 'AccessDenied'}}, 'PutObject')
        with patch.object(bronze.psycopg, 'connect', return_value=self.conn), \
             patch.object(bronze, 'KafkaConsumer', return_value=self.consumer,
                          DEFAULT_CONFIG={'socket_options': []}), \
             patch.object(bronze, 'read_progress', return_value=0), \
             patch.object(bronze, 'RecoveringS3', return_value=writer), \
             patch.object(bronze, 'save_progress', save):
            with self.assertRaises(ClientError):
                bronze.run_session(SimpleNamespace(check=False))
        save.assert_not_called()
        writer.close.assert_called_once()
        self.consumer.close.assert_called_once()
        self.conn.close.assert_called_once()

    def test_lost_checkpoint_connection_reopens_and_replays_before_committing(self):
        writer = Mock()
        # Same Kafka offset is returned again when the second session seeks 0.
        message = SimpleNamespace(offset=0, timestamp=1798761600000, value=b'{}')
        self.consumer.poll.side_effect = [
            {self.partition: [message]}, {self.partition: [message]}, KeyboardInterrupt(),
        ]
        save = Mock(side_effect=[psycopg.OperationalError('connection lost'), None])
        sleep = Mock()
        with patch.object(bronze.psycopg, 'connect', return_value=self.conn) as connect, \
             patch.object(bronze, 'KafkaConsumer', return_value=self.consumer,
                          DEFAULT_CONFIG={'socket_options': []}), \
             patch.object(bronze, 'read_progress', return_value=0) as progress, \
             patch.object(bronze, 'RecoveringS3', return_value=writer), \
             patch.object(bronze, 'save_progress', save):
            with self.assertRaises(KeyboardInterrupt):
                supervise(lambda: bronze.run_session(SimpleNamespace(check=False)), sleep)
        self.assertEqual(connect.call_count, 2)
        self.assertEqual(progress.call_count, 2)
        self.assertEqual(self.consumer.seek.call_args_list[0].args[1], 0)
        self.assertEqual(self.consumer.seek.call_args_list[1].args[1], 0)
        self.assertEqual(save.call_count, 2)
        self.assertEqual(writer.put_object.call_count, 2)
        self.assertEqual(self.conn.close.call_count, 2)
        sleep.assert_called_once_with(5)


if __name__ == '__main__':
    unittest.main()
