"""Offline checks for the asynchronous publication experiment design."""
import importlib.util
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location('planner', ROOT / 'tools/plan_async_publication.py')
planner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(planner)


class PublicationPlanTests(unittest.TestCase):
    def test_matched_controls(self):
        baseline, *cases = planner.matrix()['a1']
        self.assertEqual(baseline, {'path': 'application_only'})
        self.assertEqual(len(cases), 6)
        for direct, journal in zip(cases[:3], cases[3:]):
            self.assertEqual(direct['status'], 'within_current_settings')
            self.assertEqual(journal['journal_admission_transactions'], direct['batch_transactions'])
            self.assertEqual(journal['journal_flush_pressure_bytes'], 48 * 1024**2)
            for name in ('interval_seconds', 'batch_transactions', 'batch_rows', 'batch_bytes'):
                self.assertEqual(direct[name], journal[name])
        self.assertEqual([c['window_pressure'] for c in cases[:3]],
                         [[], ['transactions'], ['transactions', 'rows']])

    def test_one_variable_at_a_time(self):
        plan = planner.matrix()
        for name, fixed, varying in [('a2_capacity', 'interval_seconds', 'batch_transactions'),
                                     ('a2_interval', 'batch_transactions', 'interval_seconds')]:
            for path in ('direct', 'journal'):
                arm = [c for c in plan[name] if c['path'] == path]
                self.assertEqual(len({c[fixed] for c in arm}), 1)
                self.assertGreater(len({c[varying] for c in arm}), 1)
        for path in ('direct', 'journal'):
            crossover = [c for c in plan['a2_interval'] if c['path'] == path and c['interval_seconds'] == 60]
            self.assertEqual(len(crossover), 1)
            self.assertIn(crossover[0], plan['a2_capacity'])

    def test_rejected_settings_and_deadline(self):
        for path in ('direct', 'journal'):
            self.assertEqual(planner.case(path, 61, 32, 1, 1)['status'], 'unsupported')
        self.assertEqual(planner.case('direct', 10, 33, 1, 1)['status'], 'unsupported')
        self.assertEqual(planner.case('journal', 10, 33, 1, 1)['status'], 'within_current_settings')
        self.assertEqual(planner.case('direct', 1, 1, 1, 4097)['status'], 'unsupported')
        for c in planner.matrix()['deferred']['illustrative_only']:
            self.assertEqual(c['status'], 'unsupported')
            self.assertEqual(c['offered_transactions_per_window'], 2160)
            self.assertEqual(c['window_pressure'], ['rows'])
        for args in [(0, 1), (1, -1)]:
            with self.assertRaises(ValueError):
                planner.matrix(*args)

    def test_source_guards(self):
        # Force a review when either side of the matched fixture changes.
        seconds_ms = 1000 * planner.MAX_INTERVAL_SECONDS
        count = planner.MATCHED_COUNT
        rows = planner.MAX_ROWS
        size = planner.MAX_BYTES
        guards = {
            'tests/local_iceberg/wal_direct_compare.py': [f"LAKE_DIRECT_BATCH_MAX_TRANSACTIONS='{count}'",
                                                           f"{count} if self.mode=='journal_coalesced'"],
            'worker/src/direct.rs': [f'interval_ms > {seconds_ms}', f'1..={count}).contains(&max_batch_transactions)',
                                     f'1..={rows}).contains(&max_rows)', f'1..={size}).contains(&max_bytes)'],
            'experiments/wal_direct/install.sql': [f'p_transactions NOT BETWEEN 1 AND {count}',
                                                   f'jsonb_array_length(p_changes)>{rows}',
                                                   f'octet_length(p_changes::text)>{size}'],
            'extensions/lake_replication/lake_replication.c': [f'&PublishIntervalMs, 0, 0, {seconds_ms}'],
            'worker/src/supervisor.rs': [f'milliseconds > {seconds_ms}', '*4>=p.max_payload_bytes::numeric*3'],
            'worker/src/publisher.rs': [f'value("LAKE_BATCH_MAX_TRANSACTIONS", "{planner.JOURNAL_PUBLISHER_COUNT}")'],
            'migrations/0025_staging_and_journal_admission.sql': [f'max_payload_bytes bigint NOT NULL DEFAULT {planner.JOURNAL_ADMISSION_BYTES}'],
            'experiments/wal_direct/benchmark_batch_cap.sql': [f'least(p_max_rows,{rows})', f'least(p_max_bytes,{size})'],
        }
        for filename, tokens in guards.items():
            source = (ROOT / filename).read_text()
            for token in tokens:
                self.assertIn(token, source, f'Review publication planner assumptions for {filename}')
