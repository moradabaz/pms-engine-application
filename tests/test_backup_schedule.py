"""Verify backup scheduling at the 24-hour boundary without AWS calls."""
from datetime import datetime, timedelta, timezone
import importlib.util
from pathlib import Path
import unittest
path=Path(__file__).resolve().parents[1]/'scripts/backup_pms_to_s3.py'
spec=importlib.util.spec_from_file_location('backup_pms_to_s3',path)
module=importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
class BackupScheduleTests(unittest.TestCase):
    def test_schedule(self):
        now=datetime(2026,12,29,tzinfo=timezone.utc)
        self.assertTrue(module.needs_backup(None,now))
        self.assertTrue(module.needs_backup(now-timedelta(hours=24),now))
        self.assertFalse(module.needs_backup(now-timedelta(hours=23,minutes=59),now))
        self.assertTrue(module.needs_backup(now,now,force=True))
if __name__=='__main__': unittest.main()
