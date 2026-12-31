"""Check the sampling counters without relying on a particular host or load."""
import json
import unittest
from unittest.mock import patch

import native_snapshot_resources as resources


class SnapshotResourcesTest(unittest.TestCase):
    def sample(self, rows, memory):
        with patch.object(resources, 'Session') as session, patch.object(resources, 'MEMORY_CURRENT') as current, \
                patch.object(resources, 'SAMPLE_INTERVAL_SECONDS', 3600):
            session.return_value.query.side_effect = [[], *[[json.dumps(row)] for row in rows]]
            current.read_text.side_effect = memory
            sampler = resources.SnapshotResources('dbname=fixture', 'fixture_slot')
            with sampler:
                with self.assertRaises(RuntimeError):
                    sampler.summary()
                for _ in rows[1:-1]:
                    sampler._sample()
            session.return_value.close.assert_called_once()
            return sampler.summary()

    def test_peak_and_cumulative_counters_have_distinct_scopes(self):
        result = self.sample([[0, 40, 100, 1, None], [70, 60, 100, 1, None], [0, 10, 180, 3, None]],
                             ['10', '30', '20'])
        self.assertEqual(result['failures'], {})
        self.assertEqual(result['cgroup_memory'], dict(samples=3, baseline_bytes=10, peak_bytes=30, final_bytes=20))
        self.assertEqual(result['retained_wal'], dict(samples=3, baseline_bytes=40, peak_bytes=60, final_bytes=10))
        self.assertEqual(result['postgres_temp_files'], dict(samples=3, peak_live_bytes=70,
                                                           completed_bytes_delta=80, completed_files_delta=2))

    def test_unavailable_metrics_and_reset_never_become_zero_usage(self):
        result = self.sample([[0, None, 100, 3, 'start'], [0, 20, 150, 5, 'reset']], [FileNotFoundError(), '8'])
        self.assertEqual(result['failures'], dict(retained_wal_unavailable=1, cgroup_memory=1, temp_counter_reset=1))
        for name in ('retained_wal', 'cgroup_memory'):
            self.assertIsNone(result[name]['baseline_bytes'])
        for name in ('completed_bytes_delta', 'completed_files_delta'):
            self.assertIsNone(result['postgres_temp_files'][name])

    def test_invalid_slot_rejected_before_sampling(self):
        with self.assertRaises(ValueError):
            resources.SnapshotResources('dbname=fixture', "bad'slot")
