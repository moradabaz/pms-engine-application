"""Exercise renewal decisions without contacting AWS or Docker."""
from datetime import datetime, timedelta, timezone
import importlib.util
from pathlib import Path
import unittest
from unittest.mock import patch

path = Path(__file__).resolve().parents[1] / 'scripts/renew_aws_history.py'
spec = importlib.util.spec_from_file_location('renew_aws_history', path)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)

class RenewalTests(unittest.TestCase):
    def test_expiry_threshold_and_force(self):
        now = datetime(2026, 12, 29, tzinfo=timezone.utc)
        self.assertTrue(module.needs_renewal(None, now))
        self.assertTrue(module.needs_renewal(now - timedelta(seconds=1), now))
        self.assertTrue(module.needs_renewal(now + timedelta(minutes=20), now))
        self.assertFalse(module.needs_renewal(now + timedelta(minutes=21), now))
        self.assertTrue(module.needs_renewal(now + timedelta(hours=1), now, force=True))

    def test_missing_or_malformed_expiration_fails_safe(self):
        with patch.object(module.subprocess, 'run') as command:
            command.return_value.returncode = 1
            command.return_value.stdout = ''
            self.assertIsNone(module.current_expiration())
            command.return_value.returncode = 0
            command.return_value.stdout = 'bad-value'
            self.assertIsNone(module.current_expiration())
            command.return_value.stdout = '2026-12-29T09:52:19Z'
            self.assertEqual(module.current_expiration().utcoffset(), timedelta(0))

if __name__ == '__main__': unittest.main()
