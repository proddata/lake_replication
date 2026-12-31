"""Deterministic checks for the archive's direct monitor."""
from contextlib import redirect_stderr, redirect_stdout
import importlib.util
import io
import json
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('monitor', Path(__file__).resolve().parents[2] /
                                             'deploy/install/check-native.py')
monitor = importlib.util.module_from_spec(spec)
spec.loader.exec_module(monitor)


class MonitorTests(unittest.TestCase):
    def setUp(self):
        self.sub = dict(subscription_name='demo', running=True, service_state='running',
                        slot_health='ready', slot_active=True, pressure_state='normal',
                        slot_name='demo_slot', wal_status='reserved', restart_lsn='0/80',
                        published_lsn='0/200', replay_floor='0/200', confirmed_flush_lsn='0/100',
                        snapshot_keeper_state=None, snapshot_keeper_age_seconds=None,
                        snapshot_cleanup_waiting=False)
        self.wal = dict(current_lsn='0/210', native_registrations=1,
                        pressure_state='normal', min_cluster_safe_wal_size=None,
                        unknown_native_slots=0, unknown_cluster_slots=0)
        self.mounts = [dict(filesystem=name, pressure_state='normal', min_free_bytes=100,
                            shared_filesystem=True, available_bytes=300, estimated_snapshot_bytes=50)
                       for name in ('data', 'wal')]
        self.report = dict(primary=True, database='application', subscriptions=[self.sub],
                           wal=self.wal, filesystems=self.mounts)

    def check(self, status, *args, **kwargs):
        result = monitor.assess(self.report, *args, **kwargs)
        self.assertEqual(result['status'], status, result)
        return result

    def test_headroom_counts_each_floor_once(self):
        self.check('ok', ['demo'], 150)
        self.assertEqual([m['remaining_bytes'] for m in self.mounts], [150, 150])
        self.check('warning', [], 151)
        self.mounts[0]['available_bytes'] = 150
        self.check('critical')

    def test_separate_mount_and_finite_safe_size(self):
        for m in self.mounts:
            m['shared_filesystem'] = False
        self.mounts[0]['available_bytes'] = 160
        self.mounts[1]['estimated_snapshot_bytes'] = 0
        self.check('ok', [], 180)
        self.wal['min_cluster_safe_wal_size'] = 179
        self.check('warning', [], 180)
        self.wal['min_cluster_safe_wal_size'] = 0
        self.check('critical')

    def test_stopped_expected_and_missing(self):
        self.sub.update(running=False, slot_active=False, published_lsn=None, replay_floor=None)
        self.check('warning')
        self.check('critical', ['demo'])
        self.check('critical', ['missing'])
        self.report['subscriptions'] = []
        self.check('unknown')

    def test_critical_beats_unknown_and_warning(self):
        self.report['primary'] = False
        self.mounts[0]['min_free_bytes'] = None
        self.check('unknown')
        self.sub.update(pressure_state='critical', recovery_action='rebuild explicitly')
        self.assertIn('rebuild explicitly', str(self.check('critical')['issues']))

    def test_incomplete_samples(self):
        self.sub['slot_active'] = False
        self.check('warning')
        self.sub['replay_floor'] = None
        self.check('unknown')
        self.sub['slot_active'] = True
        self.check('unknown')
        self.sub['replay_floor'] = '0/200'
        self.mounts[0]['available_bytes'] = None
        self.check('unknown')
        self.mounts.pop(0)
        self.check('unknown')

    def test_snapshot_keeper_pending_does_not_mask_health(self):
        for state in ('admitted', 'copying', 'cleanup_waiting', 'dispatch_pending'):
            with self.subTest(state=state):
                self.sub.update(snapshot_keeper_state=state, snapshot_keeper_age_seconds=10,
                                snapshot_cleanup_waiting=state == 'cleanup_waiting')
                self.check('warning')
        self.sub['replay_floor'] = None
        self.check('unknown')
        self.sub['pressure_state'] = 'critical'
        self.check('critical')

    def test_unknown_slots_outrank_cluster_wal_warning(self):
        self.wal['pressure_state'] = 'warning'
        self.check('warning')
        for count in ('unknown_native_slots', 'unknown_cluster_slots'):
            with self.subTest(count=count):
                self.wal[count] = 1
                self.check('unknown')
                self.wal[count] = 0
        self.wal.update(pressure_state='critical', unknown_cluster_slots=1)
        self.check('critical')

    def test_native_wal_counts_overlapping_ranges_once_and_reports_all_oldest_slots(self):
        self.sub.update(restart_lsn='1/0', retained_wal_bytes=100)
        self.report['subscriptions'].extend([
            dict(self.sub, subscription_name='stopped', slot_name='stopped_slot', restart_lsn='0/FFFFFFF0',
                 retained_wal_bytes=120, running=False, slot_active=False),
            dict(self.sub, subscription_name='another', slot_name='another_slot', restart_lsn='0/FFFFFFF0',
                 retained_wal_bytes=121),
        ])
        self.wal.update(current_lsn='1/20', native_registrations=3,
                        oldest_cluster_slot='unrelated_physical_slot', cluster_retained_wal_bytes=4096)
        result = self.check('warning')
        self.assertEqual(result['wal']['cluster_retained_wal_bytes'], 4096)
        self.assertEqual(result['native_wal'], dict(
            database='application', complete=True, oldest_restart_lsn='0/FFFFFFF0', retained_wal_bytes=48,
            limiting_slots=[dict(subscription_name='another', slot_name='another_slot'),
                            dict(subscription_name='stopped', slot_name='stopped_slot')],
            unobserved_slots=[]))

    def test_native_wal_keeps_known_distance_when_other_slots_are_unobservable(self):
        self.report['subscriptions'].extend([
            dict(self.sub, subscription_name='missing', slot_name='missing_slot', restart_lsn=None,
                 slot_health='missing', wal_status=None, pressure_state='critical'),
            dict(self.sub, subscription_name='lost', slot_name='lost_slot', restart_lsn='0/50',
                 slot_health='invalidated', wal_status='lost', pressure_state='critical'),
            dict(self.sub, subscription_name='pending', slot_name='pending_slot', restart_lsn='0/60',
                 slot_health='pending', pressure_state='unknown'),
            dict(self.sub, subscription_name='unreserved', slot_name='unreserved_slot', restart_lsn='0/70',
                 slot_health='unreserved', wal_status='unreserved', pressure_state='critical'),
        ])
        self.wal['native_registrations'] = 5
        native = self.check('critical')['native_wal']
        self.assertFalse(native['complete'])
        self.assertEqual(native['retained_wal_bytes'], 416)
        self.assertEqual(native['limiting_slots'], [dict(subscription_name='unreserved', slot_name='unreserved_slot')])
        self.assertEqual(native['unobserved_slots'], [
            dict(subscription_name='lost', slot_name='lost_slot', slot_health='invalidated'),
            dict(subscription_name='missing', slot_name='missing_slot', slot_health='missing'),
            dict(subscription_name='pending', slot_name='pending_slot', slot_health='pending'),
        ])

    def test_ready_slot_with_unavailable_wal_is_unknown(self):
        for field, value in [('restart_lsn', None), ('restart_lsn', '0/211'), ('wal_status', None)]:
            with self.subTest(field=field, value=value), patch.dict(self.sub, {field: value}):
                result = self.check('unknown')
                self.assertEqual(result['issues'], [dict(
                    level='unknown', scope='demo', reason='registered slot WAL retention could not be measured')])
                self.assertFalse(result['native_wal']['complete'])
                self.assertIsNone(result['native_wal']['oldest_restart_lsn'])
                self.assertIsNone(result['native_wal']['retained_wal_bytes'])

    def test_native_wal_completeness_requires_primary_and_registration_coverage(self):
        self.wal['native_registrations'] = 2
        native = self.check('unknown')['native_wal']
        self.assertFalse(native['complete'])
        self.assertEqual(native['retained_wal_bytes'], 400)
        self.wal['native_registrations'] = 1
        self.report['primary'] = False
        native = self.check('unknown')['native_wal']
        self.assertFalse(native['complete'])
        self.assertIsNone(native['retained_wal_bytes'])

    def test_native_wal_thresholds_apply_with_unlimited_slot_allowance(self):
        self.wal.update(cluster_retained_wal_bytes=4096, oldest_cluster_slot='unrelated_physical_slot')
        result = self.check('ok', native_wal_warning=401, native_wal_critical=402)
        self.assertEqual(result['native_wal']['warning_bytes'], 401)
        self.assertEqual(result['native_wal']['critical_bytes'], 402)
        warning, = self.check('warning', native_wal_warning=400, native_wal_critical=401)['issues']
        self.assertEqual(warning['scope'], 'native_wal')
        self.assertIn('inspect limiting slots', warning['reason'])
        critical, = self.check('critical', native_wal_warning=399, native_wal_critical=400)['issues']
        self.assertEqual(critical['scope'], 'native_wal')
        self.assertIn('WAL filesystem headroom', critical['reason'])

    def test_native_wal_thresholds_are_independently_optional(self):
        self.assertNotIn('warning_bytes', self.check('ok')['native_wal'])
        self.check('warning', native_wal_warning=400)
        self.check('critical', native_wal_critical=400)
        self.check('ok', native_wal_critical=401)

    def test_native_wal_thresholds_require_a_usable_measurement(self):
        for change in (dict(primary=False), dict(subscriptions=[]),
                       dict(wal=dict(self.wal, current_lsn=None))):
            with self.subTest(change=change), patch.dict(self.report, change):
                result = self.check('unknown', native_wal_warning=400)
                self.assertTrue(any(issue['scope'] == 'native_wal' and issue['level'] == 'unknown'
                                    for issue in result['issues']))

    def test_native_wal_thresholds_report_partial_distance_and_unknown_coverage(self):
        self.wal['native_registrations'] = 2
        result = self.check('unknown', native_wal_warning=400, native_wal_critical=401)
        self.assertEqual([issue['level'] for issue in result['issues'] if issue['scope'] == 'native_wal'],
                         ['unknown', 'warning'])
        result = self.check('critical', native_wal_warning=399, native_wal_critical=400)
        self.assertEqual([issue['level'] for issue in result['issues'] if issue['scope'] == 'native_wal'],
                         ['unknown', 'critical'])
        self.assertFalse(result['native_wal']['complete'])

    def test_native_wal_threshold_cli(self):
        out = io.StringIO()
        args = ['check-native.py', '--native-wal-warning-bytes', '399', '--native-wal-critical-bytes', '400']
        with patch.object(sys, 'argv', args), redirect_stdout(out), \
                patch.object(monitor, 'sample', return_value=self.report):
            self.assertEqual(monitor.main(), 2)
        native = json.loads(out.getvalue())['native_wal']
        self.assertEqual((native['warning_bytes'], native['critical_bytes']), (399, 400))

    def test_native_wal_threshold_cli_rejects_invalid_values_before_sampling(self):
        for args in (['--native-wal-warning-bytes', '0'], ['--native-wal-critical-bytes', '-1'],
                     ['--native-wal-warning-bytes', '1.5'],
                     ['--native-wal-warning-bytes', '2', '--native-wal-critical-bytes', '1'],
                     ['--native-wal-warning-bytes', '2', '--native-wal-critical-bytes', '2']):
            with self.subTest(args=args), patch.object(sys, 'argv', ['check-native.py', *args]), \
                    redirect_stderr(io.StringIO()), patch.object(monitor, 'sample') as sample:
                with self.assertRaises(SystemExit) as error:
                    monitor.main()
                self.assertEqual(error.exception.code, 2)
                sample.assert_not_called()

    def test_reader_retention_requires_a_strictly_larger_setting(self):
        self.assertNotIn('reader_retention', self.check('ok'))
        for seconds, status in ((0, 'critical'), (59, 'critical'), (60, 'critical'), (60.5, 'ok')):
            with self.subTest(seconds=seconds):
                self.report['reader_retention'] = {'orphan_retention_seconds': seconds}
                result = self.check(status, max_reader_seconds=60)
                self.assertEqual(result['reader_retention'], dict(max_reader_seconds=60,
                                                                  orphan_retention_seconds=seconds, status=status))
                self.assertEqual([i['scope'] for i in result['issues']],
                                 ['reader_retention'] if status == 'critical' else [])

    def test_reader_retention_unavailable_or_invalid_is_unknown(self):
        self.assertEqual(self.check('unknown', max_reader_seconds=60)['reader_retention']['status'], 'unknown')
        for seconds in (None, 'secret invalid value', 'Infinity', float('inf'), float('nan'), -1, True):
            with self.subTest(seconds=seconds):
                self.report['reader_retention'] = {'orphan_retention_seconds': seconds}
                result = self.check('unknown', max_reader_seconds=60)
                self.assertEqual(result['reader_retention'], dict(max_reader_seconds=60,
                                                                  orphan_retention_seconds=None, status='unknown'))
                self.assertNotIn('secret', json.dumps(result))
        result = self.check('critical', ['missing'], max_reader_seconds=60)
        self.assertEqual(result['reader_retention']['status'], 'unknown')

    def test_reader_retention_query_is_opt_in_and_composes_with_schema_check(self):
        with patch.object(monitor.subprocess, 'run', return_value=subprocess.CompletedProcess([], 0, stdout='{}')) as psql:
            monitor.sample(10)
            query = psql.call_args.kwargs['input']
            self.assertNotIn('lake_iceberg.table_size', query)
            self.assertNotIn('orphaned_file_retention_period', query)
            self.assertNotIn('native_schema_status', query)

            monitor.sample(10, check_schema=True, check_reader_retention=True)
            query = psql.call_args.kwargs['input']
            self.assertIn('native_schema_status', query)
            self.assertLess(query.index('lake_iceberg.table_size'), query.index('orphaned_file_retention_period'))

    def test_reader_retention_cli(self):
        out = io.StringIO()
        self.report['reader_retention'] = {'orphan_retention_seconds': 60}
        with patch.object(sys, 'argv', ['check-native.py', '--max-reader-seconds', '60']), redirect_stdout(out), \
                patch.object(monitor, 'sample', return_value=self.report) as sample:
            self.assertEqual(monitor.main(), 2)
        sample.assert_called_once_with(10, False, check_reader_retention=True, reader_login=None)
        self.assertEqual(json.loads(out.getvalue())['reader_retention']['max_reader_seconds'], 60)

    def test_reader_activity_requires_visibility_and_counts_idle_time(self):
        self.report['reader_retention'] = {'orphan_retention_seconds': 900}
        for age, hidden, expected in [(None, 0, 'ok'), (59.9, 0, 'ok'), (60, 0, 'critical'),
                                      (60, 1, 'critical'), (1, 1, 'unknown'), (None, 1, 'unknown'),
                                      (-1, 0, 'unknown')]:
            with self.subTest(age=age, hidden=hidden):
                self.report['reader_activity'] = dict(login='reader', unobservable_sessions=hidden,
                                                       open_transactions=int(age is not None), oldest_seconds=age)
                result = self.check(expected, max_reader_seconds=60, reader_login='reader')
                self.assertEqual(result['reader_activity']['status'], expected)
        self.report['reader_activity'] = None
        self.check('unknown', max_reader_seconds=60, reader_login='reader')

    def test_reader_login_is_bound_separately(self):
        login = "reader's data"
        with patch.object(monitor.subprocess, 'run', return_value=subprocess.CompletedProcess([], 0, stdout='{}')) as psql:
            monitor.sample(10)
            self.assertNotIn('pg_stat_activity', psql.call_args.kwargs['input'])
            monitor.sample(10, check_reader_retention=True, reader_login=login)
            self.assertIn('reader_login=' + login, psql.call_args.args[0])
            self.assertNotIn(login, psql.call_args.kwargs['input'])
            self.assertIn(":'reader_login'", psql.call_args.kwargs['input'])

    def test_reader_login_requires_budget(self):
        with patch.object(sys, 'argv', ['check-native.py', '--reader-login', 'reader']), redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as error:
                monitor.main()
            self.assertEqual(error.exception.code, 2)

    def test_reader_retention_cli_requires_positive_integer(self):
        for value in ('0', '-1', '1.5'):
            with self.subTest(value=value), patch.object(sys, 'argv', ['check-native.py', '--max-reader-seconds', value]), \
                    redirect_stderr(io.StringIO()), patch.object(monitor, 'sample') as sample:
                with self.assertRaises(SystemExit) as error:
                    monitor.main()
                self.assertEqual(error.exception.code, 2)
                sample.assert_not_called()

    def set_spill_sample(self):
        self.sub.update(streaming_enabled=True, spill_sample_state='current',
                        spill_sample_at='2026-12-29T10:00:00+00:00',
                        spill_device=42, spill_charged_bytes=10,
                        spill_abandoned_bytes=0, spill_reservations=1,
                        spill_filesystem_charged_bytes=20, spill_filesystem_abandoned_bytes=0,
                        spill_filesystem_limit_bytes=200, spill_subscription_limit_bytes=100,
                        spill_available_bytes=120, spill_available_inodes=1000,
                        spill_min_free_bytes=100, spill_extent_bytes=10)

    def test_nonstreamed_subscription_ignores_spill(self):
        self.check('ok')
        self.sub.update(streaming_enabled=False, spill_sample_state='unavailable')
        self.check('ok')

    def test_spill_sample_missing_stale_or_incomplete(self):
        self.sub['streaming_enabled'] = True
        self.assertEqual(self.check('unknown')['issues'][0]['reason'], 'spill sample is unavailable')
        self.set_spill_sample()
        self.check('ok')
        self.sub['spill_available_bytes'] = None
        self.assertEqual(self.check('unknown')['issues'][0]['reason'], 'spill sample counters are incomplete')
        self.sub.update(spill_sample_state='stale', spill_abandoned_bytes=5)
        self.assertEqual(self.check('unknown')['issues'], [dict(
            level='unknown', scope='demo', reason='spill sample is stale')])
        self.sub.update(pressure_state='critical', recovery_action='rebuild explicitly')
        self.assertEqual(len(self.check('critical')['issues']), 2)

    def test_shared_spill_requires_enough_capacity_for_another_extent(self):
        self.set_spill_sample()
        self.sub.update(spill_filesystem_charged_bytes=120, spill_extent_bytes=80)
        self.check('ok')
        self.sub['spill_filesystem_charged_bytes'] += 1
        self.assertEqual(self.check('warning')['issues'][0]['reason'],
                         'spill filesystem limit cannot fit another extent')

    def test_spill_pressure_alerts_are_independent(self):
        self.set_spill_sample()
        self.sub.update(spill_charged_bytes=90, spill_filesystem_charged_bytes=180,
                        spill_filesystem_abandoned_bytes=10, spill_available_bytes=110,
                        spill_available_inodes=0)
        reasons = {item['reason'] for item in self.check('warning')['issues']}
        self.assertEqual(reasons, {
            'abandoned spill claims remain charged',
            'spill subscription byte limit is at least 90% charged',
            'spill filesystem byte limit is at least 90% charged',
            'spill filesystem free bytes are near or below the floor',
            'spill filesystem has no free inodes',
        })
        self.sub.update(spill_charged_bytes=89, spill_filesystem_charged_bytes=179,
                        spill_filesystem_abandoned_bytes=0, spill_available_bytes=111,
                        spill_available_inodes=1)
        self.check('ok')
        self.sub['spill_abandoned_bytes'] = 1
        self.assertEqual(len(self.check('warning')['issues']), 1)

    def test_known_filesystem_floor_with_missing_estimate(self):
        mount = self.mounts[1]
        mount.update(pressure_state='unknown', estimated_snapshot_bytes=None, available_bytes=101)
        self.check('unknown')
        for available in (100, 99):
            with self.subTest(available=available):
                mount['available_bytes'] = available
                self.check('critical')

    def test_frozen_schema_status(self):
        self.report['schema'] = []
        self.check('unknown')
        row = dict(subscription_name='demo', status='unchanged')
        self.report['schema'].append(row)
        self.check('ok')
        for state in ('drift', 'invalid_control', 'nullable_append_candidate'):
            row['status'] = state
            self.check('critical')
        row['status'] = 'not_activated'
        self.check('unknown')

    def test_psql_failure_never_echoes_diagnostics(self):
        for error in (subprocess.TimeoutExpired('psql', 10),
                      subprocess.CalledProcessError(1, 'psql', stderr='secret connection error'),
                      ValueError('secret invalid data')):
            out = io.StringIO()
            with patch.object(sys, 'argv', ['check-native.py']), redirect_stdout(out), \
                    patch.object(monitor, 'sample', side_effect=error):
                self.assertEqual(monitor.main(), 3)
            self.assertEqual(json.loads(out.getvalue())['status'], 'unknown')
            self.assertNotIn('secret', out.getvalue())
