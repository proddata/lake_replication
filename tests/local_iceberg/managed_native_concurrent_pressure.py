#!/usr/bin/env python3
"""Exercise overlapping source transactions, per-stream fencing and recovery with two native mirrors."""
from concurrent.futures import ThreadPoolExecutor
import sys

from managed_native_budget import ManagedNativeBudget
from session import Session


class ConcurrentPressure(ManagedNativeBudget):
    def exercise(self):
        self.install()
        self.sql('''CREATE ROLE budget_source LOGIN REPLICATION;
            CREATE ROLE budget_a_worker LOGIN;
            CREATE ROLE budget_b_worker LOGIN;
            CREATE TABLE budget_source_rows (id bigint PRIMARY KEY,note text);
            CREATE TABLE ordinary_app (id integer PRIMARY KEY);
            CREATE PUBLICATION budget_pub FOR TABLE budget_source_rows;
            GRANT SELECT ON budget_source_rows TO budget_source,budget_a_worker,budget_b_worker;''')
        for name in ('budget_a', 'budget_b'):
            credentials = chr(10).join(('LAKE_SOURCE_USER=budget_source', f'LAKE_DESTINATION_USER={name}_worker',
                                        'LAKE_SOURCE_TLS_MODE=disable', 'LAKE_DESTINATION_TLS_MODE=disable', ''))
            self.command(self.compose + ['exec', '-T', '-u', 'postgres', 'postgres', 'sh', '-ec',
                                        f'umask 077; cat > /tmp/{name}.env'], input=credentials)
            self.create(name)
            self.wait_for_sender(name)
        a, b = (self.subscription_id(name) for name in ('budget_a', 'budget_b'))
        self.sql('ALTER SUBSCRIPTION budget_a DISABLE')
        self.stopped('budget_a')
        self.sql(self.configure_subscription(a, 1024, 'NULL,NULL'))
        self.sql('ALTER SUBSCRIPTION budget_a ENABLE')
        self.wait_for_sender('budget_a')
        self.wait_feedback(a)
        parked_at = self.slot_checkpoint('budget_a')
        self.write_overlapping(1, 257)
        status = 'lake_replication.native_subscription_status'
        self.wait(f"SELECT native_failure='buffer_limit' AND NOT slot_active FROM {status} WHERE subscription_id={a}", 't')
        self.wait_pair_progress('budget_b', b, 2, 512)
        self.check('the parked subscription acknowledges none of the oversized commits', self.slot_checkpoint('budget_a'), parked_at)
        self.check('the healthy subscription publishes independently of the parked subscription', self.value(
            'SELECT count(*) FROM budget_a_mirror.budget_source_rows'), '0')
        self.sql('ALTER SUBSCRIPTION budget_a DISABLE')
        self.sql(self.configure_subscription(a, 8388608, 'NULL,NULL'))
        self.sql('ALTER SUBSCRIPTION budget_a ENABLE')
        self.wait_pair_progress('budget_a', a, 2, 512)

        checkpoints = {name: self.slot_checkpoint(name) for name in ('budget_a', 'budget_b')}
        for subscription in (a, b):
            self.sql(self.configure_subscription(subscription, 8388608, 'NULL,1'))
        try:
            self.command(self.compose + ['stop', 'storage'], timeout=30)
            self.write_overlapping(513, 769)
            self.sql("SET statement_timeout='3s'; INSERT INTO ordinary_app VALUES (1)")
            self.check('ordinary writes commit during two overlapping outage transactions', self.value(
                'SELECT count(*) FROM ordinary_app'), '1')
            self.wait(f"SELECT count(*) FROM {status} WHERE subscription_id IN ({a},{b}) "
                      "AND pressure_state='critical' AND total_failures>0 AND commits=2", '2', timeout=120)
            self.check('storage failure advances neither slot',
                       {name: self.slot_checkpoint(name) for name in checkpoints}, checkpoints)
        finally:
            self.command(self.compose + ['start', 'storage'], timeout=30)
        self.wait_pair_progress('budget_a', a, 4, 1024)
        self.wait_pair_progress('budget_b', b, 4, 1024)
        for name in checkpoints:
            self.sql(f'DROP SUBSCRIPTION {name}')
        self.check('both drops release CDC capacity', self.reservation_totals(), [0, 0])
        self.check('both drops remove their original slots', self.value(
            "SELECT count(*) FROM pg_replication_slots WHERE slot_name IN ('budget_a','budget_b')"), '0')

    def write_overlapping(self, first, second):
        a, b = (Session(self.sql_args()) for _ in range(2))
        try:
            for client, begin in ((a, first), (b, second)):
                client.query(f'''BEGIN; SET LOCAL statement_timeout='3s'; INSERT INTO budget_source_rows
                    SELECT i,repeat(md5(i::text),32) FROM generate_series({begin},{begin+255}) i''')
            with ThreadPoolExecutor(max_workers=2) as pool:
                commits = [pool.submit(client.query, 'COMMIT') for client in (a, b)]
                for commit in commits:
                    commit.result()
        finally:
            a.close()
            b.close()

    def wait_pair_progress(self, name, subscription, commits, rows):
        self.wait(f'SELECT commits FROM lake_direct_{subscription}.stream', str(commits), timeout=150)
        self.wait_feedback(subscription)
        self.check(name + ' has every expected row', self.value(
            f'SELECT count(*) FROM {name}_mirror.budget_source_rows'), str(rows))
        self.check(name + ' mirror exactly equals the source', self.value(f'''
            SELECT NOT EXISTS ((TABLE budget_source_rows EXCEPT ALL TABLE {name}_mirror.budget_source_rows)
                UNION ALL (TABLE {name}_mirror.budget_source_rows EXCEPT ALL TABLE budget_source_rows))'''), 't')


if __name__ == '__main__':
    sys.exit(ConcurrentPressure().run())
