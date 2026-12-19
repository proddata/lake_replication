#!/usr/bin/env python3
"""Installed native admission after missing or invalidated slot history."""
import argparse
import sys
import time

from managed_native import ManagedNative


class SlotLoss(ManagedNative):
    def __init__(self, mode):
        super().__init__()
        self.mode = mode
        self.evidence.update(scope=__doc__, slot_loss=mode)

    def denied(self, name, sql, message):
        result = self.sql(sql, required=False)
        self.check(name, result.returncode != 0 and message in result.stderr, True)

    def starts(self, subscription):
        logs = self.command(self.compose + ['logs', '--no-color', 'postgres']).stdout
        return sum(line.endswith(f'started supervisor for subscription_id={subscription}')
                   for line in logs.splitlines())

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
        launches = self.starts(subscription)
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
            self.check('terminal state ' + stage, self.value(status), 't')
            self.check('no relaunch ' + stage, self.starts(subscription), launches + 1)
            self.check('no replacement slot ' + stage, self.value(lost), 't')
            self.check('unchanged progress ' + stage, self.value(progress), before)
            self.native_equal()
        self.sql('ALTER SUBSCRIPTION managed_native DISABLE')
        self.denied('resume requires rebuild', 'ALTER SUBSCRIPTION managed_native ENABLE',
                    'requires explicit rebuild')
        super().drop_and_verify(subscription)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('missing', 'invalidated'))
    sys.exit(SlotLoss(parser.parse_args().mode).run())
