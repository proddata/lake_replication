#!/usr/bin/env python3
"""Installed managed native recovery from a temporary object-store outage."""
import argparse
import json
import sys
import time

from managed_native import ManagedNative


class ManagedOutage(ManagedNative):
    def __init__(self, exhaust_retries=False):
        super().__init__()
        self.exhaust_retries = exhaust_retries

    def drop_and_verify(self, subscription):
        self.evidence['scope'] = __doc__
        self.evidence['unqualified'].extend(['physical WAL capacity', 'lost slot history'])
        self.evidence['retry_exhaustion_requested'] = self.exhaust_retries
        if self.exhaust_retries:
            # The lifecycle fixture previously killed a child intentionally.
            # Start a new generation so all eight retries belong to this outage.
            self.sql('ALTER SUBSCRIPTION managed_native DISABLE')
            self.wait("SELECT NOT active FROM pg_replication_slots WHERE slot_name='managed_native'", 't')
            self.sql('ALTER SUBSCRIPTION managed_native ENABLE')
            self.wait_feedback(subscription)
        status = (' FROM lake_replication.native_subscription_status '
                  f'WHERE subscription_id={subscription}')
        samples = self.evidence['storage_outage'] = {}

        def sample(stage):
            result = json.loads(self.value('SELECT row_to_json(s) FROM (SELECT generation, '
                'supervisor_pid, service_state, total_failures, slot_health, slot_active, '
                'native_failure, pressure_state, recovery_action, retained_wal_bytes, '
                'wal_critical_bytes, commits, publications, published_lsn, replay_floor, '
                'confirmed_flush_lsn, cdc_buffer_bytes, reserved_cdc_buffer_bytes' + status + ') s'))
            samples[stage] = result
            return result

        self.wait("SELECT slot_active AND slot_health='ready' AND pressure_state='normal'" + status, 't')
        before = sample('before')
        budget = before['cdc_buffer_bytes']
        # Set an alert above current retention. Generate more WAL with real
        # committed source rows than this margin, without advancing the slot.
        critical = before['retained_wal_bytes'] + 65536
        self.sql(f'SELECT lake_replication.set_native_subscription_budget({subscription},{budget},NULL,{critical})')
        transactions = 5
        rows = 64
        try:
            self.command(self.compose + ['stop', 'storage'], timeout=30)
            running = self.command(self.compose + ['ps', '--services', '--status', 'running']).stdout.splitlines()
            self.check('fixture object store is offline', 'storage' in running, False)
            for offset in range(transactions):
                first = 1000 + offset * rows
                self.sql(f"""SET statement_timeout='3s';
                    INSERT INTO native_source
                    SELECT i, repeat(md5(i::text),32) FROM generate_series({first},{first+rows-1}) AS i""")
            self.check('application commits while storage is unavailable', self.value(
                'SELECT count(*) FROM native_source WHERE id>=1000'), str(transactions * rows))
            self.wait(f"SELECT total_failures>{before['total_failures']}" + status, 't', timeout=120)
            if self.exhaust_retries:
                self.wait("SELECT native_failure='retry_exhausted' AND service_state='error' "
                          "AND next_retry_at IS NULL AND supervisor_pid IS NULL AND NOT slot_active" + status,
                          't', timeout=600)
            down = sample('unavailable')
            for key in ('generation', 'published_lsn', 'replay_floor', 'confirmed_flush_lsn',
                        'commits', 'publications', 'reserved_cdc_buffer_bytes'):
                self.check('storage outage preserves ' + key, down[key], before[key])
            self.check('retained WAL crosses the configured alert threshold',
                       down['retained_wal_bytes'] >= critical, True)
            guidance = 'disable and enable' if self.exhaust_retries else 'WAL'
            self.check('operator sees critical WAL pressure and recovery guidance',
                       down['pressure_state'] == 'critical' and guidance in (down['recovery_action'] or ''), True)
            if self.check_monitor:
                report = self.verify_monitor('critical', 2)
                native, = report['subscriptions']
                self.check('monitor identifies WAL pressure on the affected subscription',
                           [native['subscription_name'], native['pressure_state'],
                            native['confirmed_flush_lsn'], native['replay_floor']],
                           ['managed_native', 'critical', before['confirmed_flush_lsn'], before['replay_floor']])
            expected_failure = 'retry_exhausted' if self.exhaust_retries else None
            self.check('outage preserves healthy slot history and reports the expected failure state',
                       [down['slot_health'], down['native_failure']], ['ready', expected_failure])
        finally:
            restored = time.monotonic()
            self.command(self.compose + ['start', 'storage'], timeout=30)

        if self.exhaust_retries:
            self.check('eight retries and the final failure are recorded',
                       down['total_failures'] - before['total_failures'], 9)
            starts = self.supervisor_starts(subscription)
            self.command(self.compose + ['restart', 'postgres'], timeout=90)
            self.wait('SELECT 1', '1')
            time.sleep(3 * int(self.value('SHOW lake_replication.launcher_naptime_ms')) / 1000)
            parked = sample('after_restore_before_enable')
            for key in ('generation', 'native_failure', 'supervisor_pid', 'total_failures', 'replay_floor',
                        'confirmed_flush_lsn', 'commits', 'publications'):
                self.check('retry exhaustion survives database restart and preserves ' + key, parked[key], down[key])
            self.check('retry exhaustion prevents automatic supervisor starts after restart',
                       self.supervisor_starts(subscription), starts)
            self.sql('ALTER SUBSCRIPTION managed_native DISABLE')
            self.sql('ALTER SUBSCRIPTION managed_native ENABLE')

        expected = before['commits'] + transactions
        self.wait(f"SELECT commits={expected} AND published_lsn=replay_floor "
                  "AND replay_floor=confirmed_flush_lsn AND service_state='running' "
                  "AND slot_active AND slot_health='ready' AND native_failure IS NULL" + status,
                  't', timeout=150)
        samples['recovery_seconds'] = time.monotonic() - restored
        self.native_equal()
        self.wait_feedback(subscription)
        recovered = sample('recovered')
        if self.exhaust_retries:
            self.check('explicit recovery activates a new generation', recovered['generation'] > before['generation'], True)
        else:
            self.check('transient recovery preserves the native generation', recovered['generation'], before['generation'])
        self.check('recovery accounted for every original transaction once', recovered['commits'], expected)
        self.sql(f'SELECT lake_replication.set_native_subscription_budget({subscription},{budget},NULL,NULL)')
        self.change_and_wait("UPDATE native_source SET note='after storage recovery' WHERE id=1000")
        self.wait_feedback(subscription)
        self.check('publication continues after storage recovery', self.value(
            "SELECT pressure_state='normal' AND commits=" + str(expected+1) + status), 't')
        if self.check_monitor:
            self.verify_monitor('ok', 0)
        super().drop_and_verify(subscription)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check-monitor', action='store_true',
                        help='exercise the packaged monitor on the ordered-projection runtime')
    parser.add_argument('--exhaust-retries', action='store_true')
    args = parser.parse_args()
    fixture = ManagedOutage(args.exhaust_retries)
    fixture.check_monitor = args.check_monitor
    sys.exit(fixture.run())
