"""Unit coverage for the raw Kafka-to-S3 Bronze object format."""
from datetime import datetime, timezone
import gzip
import json
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'infra' / 'history'))
import bronze_consumer


class FakeS3:
    def __init__(self):
        self.objects = []

    def put_object(self, **kwargs):
        self.objects.append(kwargs)


class BronzeObjectTests(unittest.TestCase):
    def test_write_batch_has_audit_fields_and_date_only_prefix(self):
        loaded_at = datetime(2027, 1, 1, 13, 30, tzinfo=timezone.utc)
        message = SimpleNamespace(
            timestamp=loaded_at.timestamp() * 1000,
            offset=163122,
            value=b'{"decision_id":"d-1","price":123}',
        )
        s3 = FakeS3()

        objects, compressed_bytes = bronze_consumer.write_batch(
            s3, 'demo-bucket', 'warehouse/bronze/price-decisions',
            'price-decision-events.v1', 0, [message], loaded_at,
        )

        self.assertEqual((objects, len(s3.objects)), (1, 1))
        self.assertGreater(compressed_bytes, 0)
        uploaded = s3.objects[0]
        self.assertIn('ingest_date=2027-01-01/', uploaded['Key'])
        self.assertIn('resource_name=price-decision-events.v1/', uploaded['Key'])
        self.assertIn('offset_start=163122_offset_end_exclusive=163123', uploaded['Key'])
        self.assertNotIn('/hour=', uploaded['Key'])
        self.assertEqual(uploaded['ContentEncoding'], 'gzip')
        row = json.loads(gzip.decompress(uploaded['Body']).decode('utf-8'))
        self.assertEqual(row['_loaded_at'], '2027-01-01T13:30:00Z')
        self.assertEqual(row['resource_name'], 'price-decision-events.v1')
        self.assertEqual(row['kafka_offset'], 163122)
        self.assertEqual(row['payload'], '{"decision_id":"d-1","price":123}')

    def test_non_utf8_payload_is_preserved_as_base64(self):
        value, encoding = bronze_consumer.payload_value(b'\xff')
        self.assertEqual(encoding, 'base64')
        self.assertEqual(value, '/w==')


if __name__ == '__main__':
    unittest.main()
