"""Check that missing Kafka history never silently advances the checkpoint."""
import unittest
from kafka_consumer import validate_offset


class OffsetSafetyTests(unittest.TestCase):
    def test_new_log_must_start_at_zero(self):
        self.assertEqual(validate_offset(None, 0, 12), 0)
        with self.assertRaises(RuntimeError):
            validate_offset(None, 1, 12)

    def test_saved_offset_must_be_available(self):
        self.assertEqual(validate_offset(8, 3, 10), 8)
        for invalid in (2, 11):
            with self.assertRaises(RuntimeError):
                validate_offset(invalid, 3, 10)


if __name__ == '__main__':
    unittest.main()
