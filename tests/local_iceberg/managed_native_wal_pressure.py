#!/usr/bin/env python3
"""Check installed native and cluster WAL pressure against slot observations."""
import sys

from managed_native import ManagedNative


class ManagedWalPressure(ManagedNative):
    def drop_and_verify(self, subscription):
        view = 'lake_replication.native_wal_pressure'
        setter = 'lake_replication.set_native_wal_pressure_limits'
        self.check('the native worker cannot read cluster WAL pressure or change its limits', self.value(f'''
            SELECT NOT has_table_privilege('native_worker','{view}','SELECT')
                               AND NOT has_function_privilege('native_worker','{setter}(bigint,bigint)','EXECUTE')'''), 't')
        self.sql('CREATE ROLE wal_observer LOGIN; GRANT lake_replication_admin TO wal_observer')
        self.command(self.sql_args() + ['-c', f'SET ROLE wal_observer; SELECT pressure_state FROM {view}'])
        before = self.value(f'SELECT replay_lsn FROM lake_direct_{subscription}.stream')
        self.sql("SELECT pg_create_physical_replication_slot('fixture_wal_physical',true)")
        self.sql("SELECT pg_create_physical_replication_slot('fixture_wal_unknown')")
        self.check('physical slot with no restart position is reported separately', self.value(f'''
            SELECT physical_slots=2 AND unknown_cluster_slots>=1 AND pressure_state='unknown' FROM {view}'''), 't')
        self.sql("SELECT pg_drop_replication_slot('fixture_wal_unknown')")
        self.sql('ALTER SUBSCRIPTION managed_native DISABLE')
        self.wait("SELECT NOT active FROM pg_replication_slots WHERE slot_name='managed_native'", 't')
        self.sql("INSERT INTO native_source VALUES (1000, repeat('retained',256))")
        self.check('stopped native registrations still contribute their oldest restart LSN', self.value(f'''
            SELECT native_registrations=1 AND stopped_native_slots=1 AND oldest_native_slot='managed_native'
                AND oldest_native_restart_lsn=r.restart_lsn
                AND native_retained_wal_bytes=pg_wal_lsn_diff(current_lsn,r.restart_lsn)
            FROM {view}, pg_replication_slots r WHERE r.slot_name='managed_native' '''), 't')
        self.check('cluster distance uses one oldest slot, including other slot types', self.value(f'''
            SELECT physical_slots=1 AND cluster_slots>=3 AND oldest_cluster_slot=r.slot_name
                AND oldest_cluster_restart_lsn=r.restart_lsn
                AND cluster_retained_wal_bytes=pg_wal_lsn_diff(current_lsn,r.restart_lsn)
            FROM {view}, LATERAL (
                SELECT slot_name,restart_lsn FROM pg_replication_slots WHERE restart_lsn IS NOT NULL
                    AND invalidation_reason IS NULL AND wal_status IN ('reserved','extended','unreserved')
                ORDER BY restart_lsn,slot_name LIMIT 1
            ) r'''), 't')
        self.check('finite slot safety headroom is exposed', self.value(f'''
            SELECT min_native_safe_wal_size IS NOT NULL AND min_cluster_safe_wal_size IS NOT NULL FROM {view}'''), 't')
        bad = self.sql(f'SELECT {setter}(2,1)', required=False)
        self.check('reversed aggregate thresholds are rejected', bad.returncode != 0 and '22023:' in bad.stderr, True)
        self.sql(f'SELECT {setter}(1,NULL)')
        self.check('aggregate distance reports warning above the configured threshold', self.value(f'''
            SELECT pressure_state='warning' AND recovery_action IS NOT NULL FROM {view}'''), 't')
        self.sql(f'SELECT {setter}(NULL,1)')
        self.check('aggregate distance escalates to critical with guidance', self.value(f'''
            SELECT pressure_state='critical' AND recovery_action IS NOT NULL FROM {view}'''), 't')
        self.check('monitoring and alerts preserve the stopped slot feedback and replay floor', self.value(f'''
            SELECT replay_lsn=confirmed_flush_lsn AND replay_lsn='{before}'::pg_lsn
            FROM lake_direct_{subscription}.stream JOIN pg_replication_slots USING(slot_name)'''), 't')
        self.sql(f'SELECT {setter}(NULL,NULL)')
        self.sql('ALTER SUBSCRIPTION managed_native ENABLE')
        self.native_equal()
        self.wait_feedback(subscription)
        super().drop_and_verify(subscription)
        self.check('cluster monitoring includes the physical slot after native drop', self.value(f'''
            SELECT native_registrations=0 AND oldest_native_restart_lsn IS NULL AND physical_slots=1
            FROM {view}'''), 't')
        self.sql("SELECT pg_drop_replication_slot('fixture_wal_physical')")


if __name__ == '__main__':
    sys.exit(ManagedWalPressure().run())
