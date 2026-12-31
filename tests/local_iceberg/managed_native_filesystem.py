#!/usr/bin/env python3
"""Exercise installed native filesystem observation and snapshot refusal."""
import sys
import time

from managed_native_budget import ManagedNativeBudget


class FilesystemHeadroom(ManagedNativeBudget):
    installer_profile = 'ordered-projection'

    def exercise(self):
        self.evidence['scope'] = __doc__
        self.install()
        status = 'lake_replication.native_filesystem_pressure'
        setter = 'lake_replication.set_native_filesystem_limits'
        self.sql('''CREATE ROLE budget_source LOGIN REPLICATION;
            CREATE ROLE budget_a_worker LOGIN;
            CREATE ROLE budget_b_worker LOGIN;
            CREATE ROLE filesystem_operator;
            GRANT lake_replication_admin TO filesystem_operator;
            CREATE TABLE budget_source_rows (id bigint PRIMARY KEY,note text);
            INSERT INTO budget_source_rows VALUES (1,'snapshot');
            CREATE PUBLICATION budget_pub FOR TABLE budget_source_rows;
            GRANT SELECT ON budget_source_rows TO budget_source,budget_a_worker,budget_b_worker;''')
        for name in ('budget_a', 'budget_b'):
            self.command(self.compose + ['exec', '-T', '-u', 'postgres', 'postgres', 'sh', '-ec',
                                        f'umask 077; cat > /tmp/{name}.env'],
                         input=f'LAKE_SOURCE_USER=budget_source\nLAKE_DESTINATION_USER={name}_worker\n'
                               'LAKE_SOURCE_TLS_MODE=disable\nLAKE_DESTINATION_TLS_MODE=disable\n')

        measured = self.sql(f'''SET ROLE filesystem_operator;
            SELECT count(*) FROM {status} WHERE available_bytes>0 AND sampled_at IS NOT NULL
                AND shared_filesystem IS NOT NULL AND pressure_state='unconfigured';''')
        self.check('operator measures both filesystems without a running supervisor', measured.stdout.strip(), '2')
        self.refuse(f'SELECT {setter}(-1,0)', '22023', 'negative filesystem floor is rejected')
        self.refuse(f'BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT {setter}(0,0)', '25001',
                    'filesystem configuration requires read committed')
        self.check('native worker cannot sample private filesystem state or configure floors', self.value(f'''
            SELECT NOT has_table_privilege('budget_a_worker','{status}','SELECT')
                AND NOT has_function_privilege('budget_a_worker','{setter}(bigint,bigint)','EXECUTE')
                AND NOT has_function_privilege('budget_a_worker',
                    'lake_replication.sample_native_filesystems()','EXECUTE')'''), 't')

        self.create('budget_b', enabled=False)
        self.create('budget_a')
        self.wait_for_sender('budget_a')
        self.wait('SELECT count(*) FROM budget_a_mirror.budget_source_rows', '1')
        b = self.subscription_id('budget_b')
        self.sql(f'SELECT {setter}(NULL,9223372036854775807)')
        self.check('large WAL floor reports physical pressure', self.value(f'''
            SELECT pressure_state FROM {status} WHERE filesystem='wal' '''), 'critical')
        self.sql('ALTER SUBSCRIPTION budget_b ENABLE')
        self.wait_for_refusal(b, 'wal')
        feedback = self.slot_checkpoint('budget_b')
        self.sql("INSERT INTO budget_source_rows VALUES (2,'while the other snapshot is refused')")
        self.wait('SELECT count(*) FROM budget_a_mirror.budget_source_rows', '2')

        self.sql(f'SELECT {setter}(9223372036854775807,NULL)')
        self.wait_for_refusal(b, 'data')
        self.check('refused copies leave no reservation, mirror or activation receipt', self.value(f'''
            SELECT NOT EXISTS(SELECT FROM lake_replication.native_snapshot_status WHERE subscription_id={b})
                AND to_regclass('budget_b_mirror.budget_source_rows') IS NULL
                AND NOT EXISTS(SELECT FROM lake_direct_{b}.stream)'''), 't')
        self.check('filesystem refusals preserve the blocked slot feedback', self.slot_checkpoint('budget_b'), feedback)
        self.sql(f'SELECT {setter}(0,0)')
        self.wait_for_sender('budget_b')
        self.wait('''SELECT NOT EXISTS (
            (TABLE budget_source_rows EXCEPT ALL TABLE budget_b_mirror.budget_source_rows) UNION ALL
            (TABLE budget_b_mirror.budget_source_rows EXCEPT ALL TABLE budget_source_rows))''', 't')
        self.wait_feedback(b)
        self.sql('DROP SUBSCRIPTION budget_a; DROP SUBSCRIPTION budget_b')

    def wait_for_refusal(self, subscription, filesystem):
        message = f'native snapshot admission refused by {filesystem} filesystem headroom (critical)'
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            log = self.command(self.compose + ['exec', '-T', '-u', 'postgres', 'postgres', 'sh', '-ec',
                f'cat "$PGDATA"/lake_replication_logs/lake_replication_db*_{subscription}_supervisor.log'],
                required=False).stdout
            if message in log:
                self.check(f'new snapshot refused by {filesystem} headroom', True, True)
                return
            time.sleep(.2)
        raise AssertionError(message)


if __name__ == '__main__':
    sys.exit(FilesystemHeadroom().run())
