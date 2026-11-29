import unittest
from datetime import datetime, timezone

from app.alerting import (
    alert_fingerprint,
    rolling_zscore,
    should_fire_anomaly,
    should_fire_threshold,
    time_bucket,
)


class TestAlerting(unittest.TestCase):
    def test_threshold(self):
        self.assertTrue(should_fire_threshold(101, 100))
        self.assertFalse(should_fire_threshold(100, 100))

    def test_zscore_spike(self):
        baseline = [10.0, 11.0, 9.0, 10.0, 12.0, 10.0, 11.0, 9.0]
        self.assertGreater(rolling_zscore(40.0, baseline), 3.0)

    def test_zscore_short_baseline_is_zero(self):
        self.assertEqual(rolling_zscore(100.0, [1.0, 2.0]), 0.0)

    def test_anomaly_requires_min_count(self):
        baseline = [1.0, 1.0, 1.0, 1.0, 1.0, 1.0]
        fire, _z = should_fire_anomaly(3, baseline, z_threshold=3.0, min_count=10)
        self.assertFalse(fire)
        fire, _z = should_fire_anomaly(50, baseline, z_threshold=3.0, min_count=10)
        self.assertTrue(fire)

    def test_fingerprint_dedupes_within_bucket(self):
        now = datetime(2026, 1, 1, 12, 3, tzinfo=timezone.utc)
        bucket = time_bucket(now, 5)
        fp1 = alert_fingerprint("tenant-a", "rule-1", bucket)
        fp2 = alert_fingerprint("tenant-a", "rule-1", bucket)
        fp3 = alert_fingerprint("tenant-a", "rule-1", time_bucket(
            datetime(2026, 1, 1, 12, 7, tzinfo=timezone.utc), 5))
        self.assertEqual(fp1, fp2)
        self.assertNotEqual(fp1, fp3)


if __name__ == "__main__":
    unittest.main()
