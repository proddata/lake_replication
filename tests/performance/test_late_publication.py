import contextlib
import hashlib
import io
import json
import os
from datetime import datetime, timezone
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

root = Path(__file__).resolve().parents[2]
original_path = sys.path.copy()
sys.path[:0] = [str(root / 'tests/local_iceberg'), str(root / 'tools')]
import wal_direct_late_job as job
import analyze_late_publication as analysis
sys.path[:] = original_path

class LatePublicationTests(unittest.TestCase):
    def test_preflight_guards(self):
        with tempfile.TemporaryDirectory() as scratch:
            workspace = Path(scratch)
            source = {'workload': {'transactions': 28800}, 'concurrent_reader': {'enabled': False},
                      'measurement': {'before': {'pgduck': {'memory_max': str(3072 * 2**20)}}}, 'files_sha256': {}}
            recorded = workspace / 'recorded.json'
            recorded.write_text(json.dumps(source))
            cases = (
                (['--fresh-control', '--engine-memory-mib', '3072'], 'missing test image'),
                (['--baseline', str(recorded), '--engine-memory-mib', '3072'], 'baseline executable harness differs'),
            )
            settings = {key: 'test-image' for key in job.IMAGE_KEYS}
            for index, (args, expected_error) in enumerate(cases):
                output = workspace / f'preflight-{index}'
                with patch.dict(os.environ, settings), patch.object(sys, 'argv', ['job', *args, '--output', str(output)]), \
                        patch.object(job, 'inspect_image', side_effect=RuntimeError('missing test image')), \
                        contextlib.redirect_stderr(io.StringIO()):
                    self.assertEqual(job.main(), 1)
                status = json.loads((output / 'status.json').read_text())
                self.assertEqual(status['outcome'], 'invalid')
                self.assertIn(expected_error, status['error'])
            with patch.object(sys, 'argv', ['job', '--fresh-control', '--engine-memory-mib', '2048']), \
                    contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as raised:
                    job.main()
                self.assertEqual(raised.exception.code, 2)

    def test_aligned_profile_windows(self):
        with tempfile.TemporaryDirectory() as scratch:
            workspace = Path(scratch)
            clock = 1787815000
            data = dict(write_start_clock=dict(epoch=clock, monotonic=555),
                        profile_schedule=dict(epoch=clock-2, windows=job.profile_schedule(False)),
                        workload=dict(transactions=28800), file_samples=[], status='error',
                        error='mirror failed to drain within its bounded timeout', cleanup_returncode=0, images={})
            logs = []
            for name, second, lsn, cpu, count, backlog in (
                    ('early', 550, '0/10', .08, 80, 16), ('early', 560, '0/20', .12, 160, 16),
                    ('late', 2950, '0/30', .16, 160, 100), ('late', 2960, '0/40', .24, 320, 108)):
                record = dict(boundary=f'{name}:{lsn}:8', exit_code=0, unfinished_depth=0, aborted_calls=0,
                              backend_cpu_seconds=cpu * 2, wall_seconds=1.0, stages=[dict(name='catalog_load', amount=count,
                                                                       backend_cpu_seconds=cpu, wall_seconds=cpu*2)])
                timestamp = datetime.fromtimestamp(clock + second, timezone.utc).isoformat().replace('+00:00', 'Z')
                logs.append(f'postgres-1 | {timestamp} [81] LOG:  lake_native_profile {json.dumps(record)}')
                logs.append(f'postgres-1 | {timestamp} [82] LOG:  Vacuuming iceberg table iceberg_mirror.a on database capture took {cpu*10:.3f} s')
                data['file_samples'].append(dict(monotonic_seconds=555+second, observed_source_transactions=second*8,
                     published_source_transactions=second*8-backlog, activity=[dict(backend_type='client backend',
                     wait_event_type='Lock', wait_event='advisory')]))
            analysis.capture_postgres_timing(data, '\n'.join(logs))
            result = analysis.profile_windows(data)
            early, late = result['early'], result['late']
            self.assertEqual(early['scheduled_write_phase_seconds'], [538, 658])
            self.assertEqual(early['catalog_cpu_seconds_per_transaction'], .0125)
            self.assertEqual(late['catalog_entries_returned_per_transaction'], 30)
            self.assertEqual(early['published_transactions_per_second'], 8)
            self.assertEqual(late['published_transactions_per_second'], 7.2)
            self.assertEqual(late['peak_backlog'], 108)
            self.assertEqual(early['vacuum_by_table']['iceberg_mirror.a']['median_wall_seconds'], 1)
            self.assertEqual(late['wait_observations'][0]['observations'], 2)
            result_file = workspace / 'profile.json'
            result_file.write_text(json.dumps(data))
            summary = analysis.summarize(result_file)
            self.assertEqual(summary['source_sha256'], hashlib.sha256(result_file.read_bytes()).hexdigest())
            self.assertIn('drain', summary['error'])
            self.assertIn('Catalog entries returned/TX', analysis.markdown(summary))
            reused = dict(data['native_profiles'][0], boundary='early:0/10:9')
            data['native_profiles'].append(reused)
            with self.assertRaisesRegex(ValueError, 'duplicate profile publication LSNs'):
                analysis.profile_windows(data)
