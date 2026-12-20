#!/usr/bin/env python3
"""Exercise installed managed native resource admission with two subscriptions."""
from concurrent.futures import ThreadPoolExecutor
import json
import sys

from managed_native import ManagedNative
from session import Session


class ManagedNativeBudget(ManagedNative):
    def configure(self, subscriptions, buffer_bytes):
        def sql_value(value):
            return 'NULL' if value is None else str(value)

        self.sql(f'SELECT lake_replication.set_native_resource_limits('
                 f'{sql_value(subscriptions)}, {sql_value(buffer_bytes)})')

    def reservation_totals(self):
        return json.loads(self.value('''SELECT json_build_array(reserved_subscriptions,reserved_cdc_buffer_bytes)
            FROM lake_replication.native_resource_limits WHERE id'''))

    def subscription_id(self, name):
        return int(self.value(f'''SELECT subscription_id FROM lake_replication.subscriptions
            WHERE subscription_name='{name}' '''))

    def create(self, name, required=True, enabled=True):
        ddl = f'''CREATE SUBSCRIPTION {name} CONNECTION
            'host=127.0.0.1 port=5432 dbname=capture user=budget_source sslmode=disable'
            PUBLICATION budget_pub WITH (lake_target='iceberg', lake_publication_mode='native',
                  lake_native_worker='{name}_worker', lake_target_schema='{name}_mirror',
                  lake_credential_file='/tmp/{name}.env')'''
        if not enabled:
            ddl = f'BEGIN; {ddl}; ALTER SUBSCRIPTION {name} DISABLE; COMMIT'
        return self.sql(ddl, required=required)

    def stopped(self, name):
        return self.wait(f"SELECT NOT active FROM pg_replication_slots WHERE slot_name='{name}'", 't')

    def slot_checkpoint(self, name):
        return self.value(f"SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='{name}'")

    def configure_subscription(self, subscription, buffer_bytes, warnings='10000,20000'):
        return f'''SELECT lake_replication.set_native_subscription_budget(
            {subscription},{buffer_bytes},{warnings})'''

    def refuse(self, query, code, label):
        result = self.sql(query, required=False)
        self.check(label, result.returncode != 0 and f'{code}:' in result.stderr, True)

    def wait_for_sender(self, name):
        self.wait(f"SELECT active FROM pg_replication_slots WHERE slot_name='{name}'", 't')

    def exercise(self):
        self.install()
        self.sql('''CREATE ROLE budget_source LOGIN REPLICATION;
            CREATE ROLE budget_a_worker LOGIN;
            CREATE ROLE budget_b_worker LOGIN;
            CREATE TABLE budget_source_rows (id bigint PRIMARY KEY,note text);
            CREATE PUBLICATION budget_pub FOR TABLE budget_source_rows;
            GRANT SELECT ON budget_source_rows TO budget_source,budget_a_worker,budget_b_worker;''')
        for name in ('budget_a', 'budget_b'):
            self.command(self.compose + ['exec', '-T', '-u', 'postgres', 'postgres', 'sh', '-ec',
                                        f'umask 077; cat > /tmp/{name}.env'],
                input=f'LAKE_SOURCE_USER=budget_source\nLAKE_DESTINATION_USER={name}_worker\n'
                      'LAKE_SOURCE_TLS_MODE=disable\nLAKE_DESTINATION_TLS_MODE=disable\n')
        self.configure(1, None)
        self.create('budget_a')
        self.wait_for_sender('budget_a')
        sub_a = self.subscription_id('budget_a')
        self.check('fresh native registration reserves the default CDC buffer', self.reservation_totals(), [1, 8388608])
        denied = self.create('budget_b', required=False)
        self.check('count pressure rejects a competing CREATE',
                   denied.returncode != 0 and '53000:' in denied.stderr, True)
        self.check('refused CREATE leaves no launch, slot, or target schema', self.value('''SELECT
            NOT EXISTS(SELECT FROM lake_replication.worker_launch_config WHERE slot_name='budget_b')
            AND NOT EXISTS(SELECT FROM pg_replication_slots WHERE slot_name='budget_b')
            AND to_regnamespace('budget_b_mirror') IS NULL'''), 't')
        self.refuse('SELECT lake_replication.set_native_resource_limits(1,8388607)', '53000',
                    'controller cannot lower the aggregate ceiling below current reservations')
        self.refuse(self.configure_subscription(sub_a, 1048576), '55000',
                    'controller cannot change the CDC buffer in a running generation')
        self.sql(self.configure_subscription(sub_a, 8388608))
        self.refuse(self.configure_subscription(sub_a, 8388608, '20000,10000'), '22023',
                    'reversed WAL thresholds are rejected')
        self.check('worker cannot read or edit the controller resource budget', self.value('''SELECT
            NOT has_table_privilege('budget_a_worker','lake_replication.native_resource_limits','SELECT')
            AND NOT has_function_privilege('budget_a_worker',
                 'lake_replication.set_native_resource_limits(integer,bigint)','EXECUTE')
            AND NOT has_function_privilege('budget_a_worker',
                 'lake_replication.set_native_subscription_budget(bigint,integer,bigint,bigint)','EXECUTE')'''), 't')

        self.sql('ALTER SUBSCRIPTION budget_a DISABLE')
        self.stopped('budget_a')
        self.check('explicit stop releases the full reservation', self.reservation_totals(), [0, 0])
        self.create('budget_b')
        self.wait_for_sender('budget_b')
        self.sql('ALTER SUBSCRIPTION budget_b DISABLE')
        self.stopped('budget_b')
        sub_b = self.subscription_id('budget_b')
        self.sql(self.configure_subscription(sub_a, 1048576))
        self.sql(self.configure_subscription(sub_b, 1048576))
        self.configure(2, 1048576)
        slot_before = self.slot_checkpoint('budget_b')
        generation_before = self.value(f'''SELECT config_generation, desired_state
            FROM lake_replication.worker_launch_config WHERE subscription_id={sub_b}''')
        self.competing_enables()
        self.check('only the successful concurrent enable consumes the aggregate buffer',
                   self.reservation_totals(), [1, 1048576])
        self.check('refused enable preserves slot feedback', self.slot_checkpoint('budget_b'), slot_before)
        self.check('refused enable preserves launch state and generation', self.value(f'''SELECT
            config_generation, desired_state FROM lake_replication.worker_launch_config
            WHERE subscription_id={sub_b}'''), generation_before)
        self.stopped('budget_b')
        self.wait_for_sender('budget_a')
        self.sql("INSERT INTO budget_source_rows VALUES (1,'pending for the stopped subscription')")
        self.wait('SELECT count(*) FROM budget_a_mirror.budget_source_rows', '1')
        self.check('active first stream publishes while the second retains its slot',
                   self.value('SELECT count(*) FROM budget_b_mirror.budget_source_rows'), '0')
        self.configure(2, 2097152)
        self.sql('ALTER SUBSCRIPTION budget_b ENABLE')
        self.wait_for_sender('budget_b')
        self.wait('SELECT count(*) FROM budget_b_mirror.budget_source_rows', '1')
        self.check('both mirrors catch up after raising the ceiling', self.value('''SELECT NOT EXISTS (
            (TABLE budget_source_rows EXCEPT ALL TABLE budget_a_mirror.budget_source_rows)
            UNION ALL (TABLE budget_a_mirror.budget_source_rows EXCEPT ALL TABLE budget_source_rows)
            UNION ALL (TABLE budget_source_rows EXCEPT ALL TABLE budget_b_mirror.budget_source_rows)
            UNION ALL (TABLE budget_b_mirror.budget_source_rows EXCEPT ALL TABLE budget_source_rows))'''), 't')
        self.check('both enabled streams reserve their own configured buffer', self.reservation_totals(), [2, 2097152])
        self.sql('DROP SUBSCRIPTION budget_a')
        self.sql('DROP SUBSCRIPTION budget_b')
        self.check('drop releases reservations for both streams', self.reservation_totals(), [0, 0])

    def competing_enables(self):
        with ThreadPoolExecutor(max_workers=1) as contender:
            admitted = Session(self.sql_args())
            try:
                first_pid = int(admitted.query('SELECT pg_backend_pid()')[0])
                admitted.query('BEGIN; ALTER SUBSCRIPTION budget_a ENABLE')
                second = contender.submit(self.sql, '''SET application_name='budget_contender';
                    ALTER SUBSCRIPTION budget_b ENABLE''', required=False)
                self.wait(f'''SELECT EXISTS (SELECT FROM pg_stat_activity
                    WHERE application_name='budget_contender' AND {first_pid}=ANY(pg_blocking_pids(pid)))''',
                    't', timeout=10)
                admitted.query('COMMIT')
                denied = second.result(timeout=10)
                self.check('concurrent enable is refused by the aggregate buffer ceiling',
                           denied.returncode != 0 and '53000:' in denied.stderr, True)
            finally:
                admitted.close()


if __name__ == '__main__':
    sys.exit(ManagedNativeBudget().run())
