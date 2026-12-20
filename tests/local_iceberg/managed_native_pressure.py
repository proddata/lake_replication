#!/usr/bin/env python3
"""Installed CDC budget exhaustion, operator monitoring and recovery from retained WAL."""
import sys
import time

from managed_native import ManagedNative


class ManagedPressure(ManagedNative):
    def drop_and_verify(self, subscription):
        status = (' FROM lake_replication.native_subscription_status '
                  f'WHERE subscription_id={subscription}')
        self.wait('SELECT native_sample_generation=generation AND native_sample_rss_bytes>0 '
                  'AND native_sample_at IS NOT NULL AND NOT streaming_enabled' + status, 't')
        self.check('admin sees live native publication and feedback', self.value(
            "SET ROLE lake_replication_admin; SELECT slot_active AND slot_health='ready' "
            'AND published_lsn=replay_floor AND replay_floor=confirmed_flush_lsn '
            'AND commits>0 AND publications>0 AND mean_commits_per_publication>=1 '
            "AND reserved_subscriptions=1 AND pressure_state='normal'" + status), 't')
        self.check('native worker cannot read the operator interface', self.value('''SELECT
            NOT has_table_privilege('native_worker','lake_replication.native_subscription_status','SELECT')
            AND NOT has_function_privilege('native_worker','lake_replication.native_receipt(bigint)','EXECUTE')'''), 't')
        self.sql('ALTER SUBSCRIPTION managed_native DISABLE')
        self.wait('SELECT NOT slot_active' + status, 't')
        self.sql(f'''SET ROLE lake_replication_admin;
            SELECT lake_replication.set_native_subscription_budget({subscription},1024,1,NULL)''')
        self.sql("INSERT INTO native_source VALUES (6,repeat('large',3000))")
        self.check('WAL pressure remains visible while stopped', self.value(
            "SELECT pressure_state='warning' AND retained_wal_bytes>0 AND recovery_action IS NOT NULL" + status), 't')
        self.sql(f'SELECT lake_replication.set_native_subscription_budget({subscription},1024,1,2)')
        self.check('critical WAL threshold takes precedence over warning', self.value(
            'SELECT pressure_state' + status), 'critical')
        checkpoint = 'SELECT published_lsn,replay_floor,confirmed_flush_lsn,commits,publications' + status
        before = self.value(checkpoint)
        previous = self.value('SELECT generation' + status)
        self.sql('ALTER SUBSCRIPTION managed_native ENABLE')
        self.wait("SELECT native_failure='buffer_limit' AND service_state='error' AND next_retry_at IS NULL "
                  "AND NOT slot_active AND recovery_action LIKE 'disable,%'" + status, 't', timeout=25)
        time.sleep(3 * int(self.value('SHOW lake_replication.launcher_naptime_ms')) / 1000)
        self.check('oversized transaction cannot advance the checkpoint or WAL feedback',
                   self.value(checkpoint), before)
        self.check('blocked generation retains reservation', self.value(
            'SELECT reserved_cdc_buffer_bytes=1024 AND supervisor_pid IS NULL' + status), 't')
        self.check('oversized transaction remains unpublished', self.value(
            'SELECT count(*) FROM native_mirror.native_source WHERE id=6'), '0')
        self.command(self.compose + ['restart', 'postgres'])
        self.wait('SELECT 1', '1')
        self.wait("SELECT native_failure='buffer_limit' AND NOT slot_active" + status, 't')
        self.sql('ALTER SUBSCRIPTION managed_native DISABLE')
        self.sql(f'SELECT lake_replication.set_native_subscription_budget({subscription},8388608,NULL,NULL)')
        self.sql('ALTER SUBSCRIPTION managed_native ENABLE')
        self.native_equal()
        self.wait_feedback(subscription)
        self.sql(f'''SET SESSION AUTHORIZATION native_worker;
            SELECT lake_replication.report_native_buffer_limit({subscription},{previous})''')
        self.check('stale report cannot fence the recovered subscription', self.value(
            "SELECT native_failure IS NULL AND pressure_state='normal' AND slot_active" + status), 't')
        self.check('retained transaction published exactly once', self.value(
            'SELECT commits' + status), str(int(before.split('|')[3])+1))
        self.evidence['recovered_status'] = self.value('SELECT row_to_json(s) FROM '
            f'lake_replication.native_subscription_status s WHERE subscription_id={subscription}')
        super().drop_and_verify(subscription)
        self.check('drop clears resource and status rows', self.value('SELECT count(*)' + status), '0')


if __name__ == '__main__':
    sys.exit(ManagedPressure().run())
