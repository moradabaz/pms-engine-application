"""Network-free regression checks for the platform Kafka producer client."""
from pathlib import Path
import socket
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import kafka
from kafka.producer.record_accumulator import RecordAccumulator
from kafka.producer.sender import Sender
from kafka.structs import OffsetAndMetadata, TopicPartition


class KafkaClientIdleTests(unittest.TestCase):
    def setUp(self):
        self.network = patch.object(socket, 'socket', side_effect=AssertionError('Network forbidden'))
        self.network.start()
        self.addCleanup(self.network.stop)
        self.accumulator = RecordAccumulator()
        client = Mock()
        # Construct the sender, but never start its thread or a Kafka client.
        self.sender = Sender(client, client.cluster, self.accumulator)
        self.accumulator.maybe_update_next_batch_expiry_time(SimpleNamespace(created=1000))

    def test_completed_batch_expiry_does_not_force_idle_zero_wait(self):
        self.assertLess(self.accumulator.next_expiry_time_ms, 1121 * 1000)
        timeout = self.sender._send_producer_data(now=1121)
        self.assertGreater(timeout, 0)
        self.assertEqual(self.accumulator.next_expiry_time_ms, float('inf'))
        self.sender._client.send.assert_not_called()
        self.assertFalse(self.sender.is_alive())

    def test_active_batch_deadline_is_recomputed_after_reset(self):
        partition = TopicPartition('prices', 0)
        batch = SimpleNamespace(created=1120, has_reached_delivery_timeout=lambda *a, **k: False)
        self.sender._in_flight_batches[partition] = [(batch.created, batch)]
        timeout = self.sender._send_producer_data(now=1121)
        self.assertEqual(timeout, 119000)
        self.assertEqual(self.accumulator.next_expiry_time_ms, 1240000)

    def test_explicit_offset_commit_keeps_leader_epoch(self):
        commit = OffsetAndMetadata(11, None, 7)
        self.assertEqual((commit.offset, commit.metadata, commit.leader_epoch), (11, None, 7))

    def test_build_pins_match_tested_client(self):
        root = Path(__file__).resolve().parents[1]
        self.assertEqual(kafka.__version__, '2.2.15')
        for path in ('infra/flink/Dockerfile', 'infra/history/Dockerfile', 'requirements.txt'):
            self.assertIn('kafka-python=='+kafka.__version__, (root/path).read_text())


if __name__ == '__main__':
    unittest.main()
