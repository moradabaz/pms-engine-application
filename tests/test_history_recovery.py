"""Exercise wake-up failures without changing clocks or contacting AWS."""
from datetime import datetime, timezone
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from botocore.exceptions import ClientError, EndpointConnectionError
from kafka.errors import KafkaTimeoutError
import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'infra/history'))
from bronze_consumer import write_batch
from history_recovery import RecoveringS3, recoverable, supervise


def aws_error(code):
    return ClientError({'Error': {'Code': code}}, 'PutObject')


class RecoveryTests(unittest.TestCase):
    def test_clock_skew_retries_identical_object_with_new_client(self):
        failed, working = Mock(), Mock()
        failed.put_object.side_effect = aws_error('RequestTimeTooSkewed')
        factory = Mock(side_effect=[failed, working])
        sleep = Mock()
        writer = RecoveringS3('eu-west-1', factory, sleep)
        loaded = datetime(2027, 1, 1, tzinfo=timezone.utc)
        message = SimpleNamespace(timestamp=loaded.timestamp()*1000, offset=42, value=b'{}')
        count, _ = write_batch(writer, 'bucket', 'bronze', 'prices', 0, [message], loaded)
        self.assertEqual(count, 1)
        self.assertEqual(failed.put_object.call_args, working.put_object.call_args)
        failed.close.assert_called_once()
        sleep.assert_called_once_with(1)

    def test_access_denied_fails_without_retry(self):
        client, sleep = Mock(), Mock()
        client.put_object.side_effect = aws_error('AccessDenied')
        writer = RecoveringS3('eu-west-1', lambda: client, sleep)
        with self.assertRaises(ClientError):
            writer.put_object(Bucket='bucket', Key='key', Body=b'fixed')
        sleep.assert_not_called()
        self.assertFalse(recoverable(aws_error('SignatureDoesNotMatch')))

    def test_retry_exhaustion_is_bounded_and_propagates(self):
        client, sleep = Mock(), Mock()
        client.put_object.side_effect = aws_error('RequestTimeTooSkewed')
        writer = RecoveringS3('eu-west-1', lambda: client, sleep)
        with self.assertRaises(ClientError):
            writer.put_object(Bucket='bucket', Key='key', Body=b'fixed')
        self.assertEqual(client.put_object.call_count, 6)
        self.assertEqual([x.args[0] for x in sleep.call_args_list], [1, 2, 4, 8, 16])

    def test_supervisor_recovers_expired_credentials_and_lost_database(self):
        session = Mock(side_effect=[aws_error('ExpiredToken'), psycopg.OperationalError(), 'ok'])
        sleep = Mock()
        self.assertEqual(supervise(session, sleep), 'ok')
        self.assertEqual(session.call_count, 3)
        self.assertEqual([x.args[0] for x in sleep.call_args_list], [5, 10])

    def test_network_and_kafka_timeout_recover_but_retention_gap_stops(self):
        self.assertTrue(recoverable(EndpointConnectionError(endpoint_url='https://s3.example')))
        self.assertTrue(recoverable(KafkaTimeoutError()))
        session, sleep = Mock(side_effect=RuntimeError('History gap')), Mock()
        with self.assertRaisesRegex(RuntimeError, 'History gap'):
            supervise(session, sleep)
        sleep.assert_not_called()


if __name__ == '__main__':
    unittest.main()
