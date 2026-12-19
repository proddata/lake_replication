import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

with patch.object(sys, 'path', [str(Path(__file__).resolve().parents[2] / 'experiments/wal_direct/stage_profile'), *sys.path]):
    from compaction_pair import compare


class CompactionPairTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.paths = [Path(tmp.name) / str(i) for i in range(4)]
        files = {'current_files': [{'files': 6}]}
        stages = [dict(name='catalog_load', amount=120, calls=10, backend_cpu_seconds=.2, self_wall_seconds=.2),
                  dict(name='native_table_lock', self_wall_seconds=.1), dict(name='engine_wait', self_wall_seconds=.2)]
        window = dict(phase='replay', source_transactions=32, resources_before={},
                      native_stages=dict(stages=stages, wall_seconds=1),
                      files_after=files, worker_wall_seconds=1, cpu_seconds={'postgres': .5}, objects={})
        for i, path in enumerate(self.paths):
            compact = i in (1, 2)
            data = dict(project=str(i), status='passed', cleanup_returncode=0, checks=[{'passed': True}],
                        compact=compact, windows=[window, window], images={}, pg_lake_revision='fixture',
                        workload={}, writer_configuration={}, growth_windows=0, stage_runtime={},
                        selective_stats=True, statement_snapshot=True, object_trace={'categories': {}},
                        intervention=dict(before=files, elapsed_seconds=.1,
                                          after={'current_files': [{'files': 2}]} if compact else files))
            path.write_text(json.dumps(data))

    def test_counts_and_reversed_order(self):
        results = compare(self.paths)
        self.assertEqual([r['files_after'] for r in results], [6, 2, 2, 6])
        self.assertEqual(results[0]['entries_per_load'], 12)
        self.assertEqual(results[0]['catalog_cpu_ms_per_tx'], 6.25)
        self.assertEqual(results[0]['worker_s'], 2)

    def test_reject_duplicate_failed_and_mismatched_arms(self):
        with self.assertRaises(ValueError):
            compare([*self.paths[:3], self.paths[0]])
        path = self.paths[1]
        data = json.loads(path.read_text())
        for change in (dict(status='error'), dict(compact=False), dict(workload={'rows': 42}), dict(windows=[])):
            path.write_text(json.dumps(dict(data, **change)))
            with self.assertRaises(ValueError):
                compare(self.paths)
