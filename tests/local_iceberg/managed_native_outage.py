#!/usr/bin/env python3
"""Installed managed native recovery from a temporary object-store outage."""
import json
import sys
import time

from managed_native import ManagedNative


class ManagedOutage(ManagedNative):
    def drop_and_verify(self, subscription):
        self.evidence['scope'] = __doc__
        self.evidence['unqualified'].extend(['long outages', 'physical WAL capacity', 'lost slot history'])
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
            down = sample('unavailable')
            for key in ('generation', 'published_lsn', 'replay_floor', 'confirmed_flush_lsn',
                        'commits', 'publications', 'reserved_cdc_buffer_bytes'):
                self.check('storage outage preserves ' + key, down[key], before[key])
            self.check('retained WAL crosses the configured alert threshold',
                       down['retained_wal_bytes'] >= critical, True)
            self.check('operator sees critical WAL pressure and recovery guidance',
                       down['pressure_state'] == 'critical' and 'WAL' in (down['recovery_action'] or ''), True)
            self.check('transient failure preserves healthy slot history',
                       [down['slot_health'], down['native_failure']], ['ready', None])
        finally:
            restored = time.monotonic()
            self.command(self.compose + ['start', 'storage'], timeout=30)

        # Leave the subscription and supervisor alone. A replacement child
        # must recover from retained history without an operator restart.
        expected = before['commits'] + transactions
        self.wait(f"SELECT commits={expected} AND published_lsn=replay_floor "
                  "AND replay_floor=confirmed_flush_lsn AND service_state='running' "
                  "AND slot_active AND slot_health='ready' AND native_failure IS NULL" + status,
                  't', timeout=150)
        samples['recovery_seconds'] = time.monotonic() - restored
        self.native_equal()
        self.wait_feedback(subscription)
        recovered = sample('recovered')
        self.check('recovery preserved the native generation', recovered['generation'], before['generation'])
        self.check('recovery accounted for every original transaction once', recovered['commits'], expected)
        self.sql(f'SELECT lake_replication.set_native_subscription_budget({subscription},{budget},NULL,NULL)')
        self.change_and_wait("UPDATE native_source SET note='after storage recovery' WHERE id=1000")
        self.wait_feedback(subscription)
        self.check('publication continues after storage recovery', self.value(
            "SELECT pressure_state='normal' AND commits=" + str(expected+1) + status), 't')
        super().drop_and_verify(subscription)


if __name__ == '__main__':
    sys.exit(ManagedOutage().run())
