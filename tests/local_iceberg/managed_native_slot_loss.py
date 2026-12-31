#!/usr/bin/env python3
"""Installed native admission after missing or invalidated slot history."""
import argparse
import sys
import time

from managed_native import ManagedNative


class SlotLoss(ManagedNative):
    def __init__(self, mode, rebuild=False):
        super().__init__()
        self.mode = mode
        self.rebuild = rebuild
        self.evidence.update(scope=__doc__, slot_loss=mode, explicit_rebuild=rebuild)

    def denied(self, name, sql, message):
        result = self.sql(sql, required=False)
        self.check(name, result.returncode != 0 and message in result.stderr, True)

    def stop_and_verify(self):
        self.old_generation = int(self.value("SELECT generation FROM lake_replication.native_registration "
                                             "WHERE slot_name='managed_native'"))
        super().stop_and_verify()

    def drop_and_verify(self, subscription):
        slot = "FROM pg_replication_slots WHERE slot_name='managed_native'"
        self.sql('ALTER SUBSCRIPTION managed_native DISABLE')
        self.wait('SELECT NOT active ' + slot, 't')
        progress = f'SELECT row_to_json(s)::text FROM lake_direct_{subscription}.stream s'
        before = self.value(progress)
        if self.mode == 'missing':
            self.sql("SELECT pg_drop_replication_slot('managed_native')")
            lost = 'SELECT count(*)=0 ' + slot
        else:
            # PostgreSQL 18 checks idle slots during checkpoint. The journal stays active.
            self.sql("ALTER SYSTEM SET idle_replication_slot_timeout='1s'")
            self.sql('SELECT pg_reload_conf()')
            self.wait('SHOW idle_replication_slot_timeout', '1s')
            time.sleep(2)
            self.sql('CHECKPOINT')
            lost = "SELECT invalidation_reason='idle_timeout' AND NOT active " + slot
            self.wait(lost, 't', timeout=10)
            self.sql('ALTER SYSTEM RESET idle_replication_slot_timeout')
            self.sql('SELECT pg_reload_conf()')
        launches = self.supervisor_starts(subscription)
        self.sql('ALTER SUBSCRIPTION managed_native ENABLE')
        status = f'''SELECT native_failure='resync_required' AND state='error'
            AND next_retry_at IS NULL AND supervisor_pid IS NULL
            AND last_error='native logical slot requires resynchronization'
            FROM lake_replication.worker_launch_config JOIN lake_replication.service_status USING(subscription_id)
            WHERE subscription_id={subscription}'''
        self.wait(status, 't', timeout=20)
        self.wait("SELECT health_state FROM lake_replication.subscription_status "
                  "WHERE subscription_name='managed_native'", 'critical')
        self.wait(f"SELECT pressure_state='critical' AND slot_health='{self.mode}' "
                  f"AND recovery_action LIKE '%rebuild%' FROM lake_replication.native_subscription_status "
                  f"WHERE subscription_id={subscription}", 't')
        self.denied('stale preparation is fenced', f'''SET SESSION AUTHORIZATION native_worker;
            SELECT * FROM lake_replication.prepare_native_worker({subscription},{self.old_generation})''',
                    'stopped or obsolete')
        for stage in ('after polling', 'after database restart'):
            if stage == 'after database restart':
                self.command(self.compose + ['restart', 'postgres'])
                self.wait('SELECT 1', '1')
            time.sleep(3 * int(self.value('SHOW lake_replication.launcher_naptime_ms')) / 1000)
            if self.check_monitor:
                report = self.verify_monitor('critical', 2)
                native, = report['subscriptions']
                self.check('monitor recommends explicit rebuild ' + stage,
                           [native['slot_health'], 'rebuild' in (native['recovery_action'] or '')],
                           [self.mode, True])
            self.check('terminal state ' + stage, self.value(status), 't')
            self.check('no relaunch ' + stage, self.supervisor_starts(subscription), launches + 1)
            self.check('no replacement slot ' + stage, self.value(lost), 't')
            self.check('unchanged progress ' + stage, self.value(progress), before)
            self.native_equal()
        self.sql('ALTER SUBSCRIPTION managed_native DISABLE')
        self.denied('resume requires rebuild', 'ALTER SUBSCRIPTION managed_native ENABLE',
                    'requires explicit rebuild')
        super().drop_and_verify(subscription)
        if self.rebuild:
            self.exercise_rebuild(subscription)

    def exercise_rebuild(self, previous_subscription):
        self.sql("INSERT INTO native_source VALUES (900,'written after history loss')")
        self.check('published mirror remains available while rebuild is prepared', self.value(
            'SELECT count(*) FROM native_mirror.native_source WHERE id=900'), '0')
        self.sql('''CREATE SUBSCRIPTION rebuilt_native CONNECTION
            'host=127.0.0.1 port=5432 dbname=capture user=local_source sslmode=disable'
            PUBLICATION managed_native_pub WITH (lake_target='iceberg', lake_publication_mode='native',
                lake_native_worker='native_worker', lake_target_schema='rebuilt_mirror',
                lake_credential_file='/tmp/managed-native.env')''')
        rebuilt = int(self.value("SELECT subscription_id FROM lake_replication.subscriptions WHERE subscription_name='rebuilt_native'"))
        self.check('rebuild uses a fresh subscription and ownership claim', self.value(f'''
            SELECT {rebuilt}<>{previous_subscription} AND EXISTS (
              SELECT FROM lake_replication.native_registration WHERE subscription_id={rebuilt}
              AND target_schema='rebuilt_mirror' AND slot_name='rebuilt_native')'''), 't')
        self.wait("SELECT active FROM pg_replication_slots WHERE slot_name='rebuilt_native'", 't')
        self.check('fresh consistent bootstrap includes source changes after slot loss', self.value(
            'SELECT note FROM rebuilt_mirror.native_source WHERE id=900'), 'written after history loss')
        self.sql("INSERT INTO native_source VALUES (901,'new stream CDC')")
        self.wait('''SELECT NOT EXISTS ((TABLE native_source EXCEPT ALL TABLE rebuilt_mirror.native_source)
              UNION ALL (TABLE rebuilt_mirror.native_source EXCEPT ALL TABLE native_source))''', 't')
        self.wait_feedback(rebuilt)
        self.check('new stream records one original commit and owns its target', self.value(f'''
            SELECT commits=1 AND EXISTS (SELECT FROM lake_replication.native_target_identity
                WHERE subscription_id={rebuilt} AND target_oid='rebuilt_mirror.native_source'::regclass)
            FROM lake_direct_{rebuilt}.stream'''), 't')
        self.check('rebuild has left the old mirror available', self.value(
            'SELECT count(*) FROM native_mirror.native_source WHERE id IN (900,901)'), '0')
        if self.check_monitor:
            self.verify_monitor('ok', 0, 'rebuilt_native')
        self.sql('DROP SUBSCRIPTION rebuilt_native')
        self.check('rebuild owns and cleans up its separate slot', self.value('''SELECT NOT EXISTS (
            SELECT FROM pg_replication_slots WHERE slot_name IN ('managed_native','rebuilt_native'))'''), 't')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check-monitor', action='store_true',
                        help='exercise the packaged monitor on the ordered-projection runtime')
    parser.add_argument('mode', choices=('missing', 'invalidated'))
    parser.add_argument('--rebuild', action='store_true')
    args = parser.parse_args()
    fixture = SlotLoss(args.mode, args.rebuild)
    fixture.check_monitor = args.check_monitor
    sys.exit(fixture.run())
