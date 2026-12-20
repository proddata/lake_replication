#!/usr/bin/env python3
"""Exercise snapshot admission, cancellation and continuation on the installed bundle."""
import json
import sys
import time

from managed_native_budget import ManagedNativeBudget


class SnapshotBudget(ManagedNativeBudget):
    def exercise(self):
        self.install()
        self.sql('''CREATE ROLE budget_source LOGIN REPLICATION;
            CREATE ROLE budget_a_worker LOGIN;
            CREATE ROLE budget_b_worker LOGIN;
            CREATE TABLE budget_source_rows (id bigint PRIMARY KEY,note text);
            INSERT INTO budget_source_rows VALUES (1,'snapshot');
            CREATE PUBLICATION budget_pub FOR TABLE budget_source_rows;
            GRANT SELECT ON budget_source_rows TO budget_source,budget_a_worker,budget_b_worker;''')
        for name in ('budget_a', 'budget_b'):
            credentials = chr(10).join(('LAKE_SOURCE_USER=budget_source', f'LAKE_DESTINATION_USER={name}_worker',
                                        'LAKE_SOURCE_TLS_MODE=disable', 'LAKE_DESTINATION_TLS_MODE=disable', ''))
            self.command(self.compose + ['exec', '-T', '-u', 'postgres', 'postgres', 'sh', '-ec',
                                        f'umask 077; cat > /tmp/{name}.env'], input=credentials)

        # Hold the first child after its reservation and before it writes the target.
        self.command(self.compose + ['exec', '-T', '-u', 'root', 'postgres', 'sh', '-ec', '''
            worker=/usr/local/bin/lake-replication-direct-init
            mv "$worker" "$worker.real"
            cat > "$worker" <<'SH'
#!/bin/sh
if test "$LAKE_DIRECT_SLOT" = budget_a && test -f /tmp/pause-a-copy; then
    export LAKE_DIRECT_SNAPSHOT_PAUSE_MS=20000
fi
exec /usr/local/bin/lake-replication-direct-init.real "$@"
SH
            chmod 755 "$worker"
            touch /tmp/pause-a-copy
        '''])
        limits = 'lake_replication.set_native_snapshot_limits'
        status = 'lake_replication.native_snapshot_status'
        reserve = 'lake_replication.reserve_native_snapshot'
        self.sql(f'SELECT {limits}(1,NULL,NULL)')
        # Register the competitor before exporting. CREATE updates the shared
        # source identity row and would make the first copy's snapshot stale.
        self.create('budget_b', enabled=False)
        b = self.subscription_id('budget_b')
        self.create('budget_a')
        a = self.subscription_id('budget_a')
        self.wait(f'''SELECT count(*) FROM {status} r JOIN pg_replication_slots s ON s.slot_name=r.exporter_slot
            WHERE r.subscription_id={a} AND s.temporary AND s.active_pid=r.exporter_pid''', '1')
        reservation = json.loads(self.value(f'SELECT to_jsonb(s) FROM {status} s WHERE subscription_id={a}'))
        self.check('snapshot reserves its estimated heap work', reservation['estimated_copy_bytes'] > 0, True)
        self.check('snapshot reserves a separate source guard transaction',
                   reservation['attempt_id'] > 0 and reservation['guard_pid'] != reservation['backend_pid'] and
                   bool(reservation['guard_started_at']) and bool(reservation['guard_virtual_transaction']), True)
        self.check('snapshot reserves the exact original exporter',
                   reservation['exporter_pid'] not in (reservation['backend_pid'], reservation['guard_pid']) and
                   bool(reservation['exporter_started_at']) and
                   reservation['exporter_slot'] ==
                   f"lake_direct_copy_{reservation['database_oid']}_{reservation['attempt_id']}", True)
        self.refuse(f'SELECT {limits}(0,NULL,NULL)', '53000', 'active copy prevents lowering concurrency below use')
        self.refuse(f'SELECT {limits}(1,0,NULL)', '53000', 'active copy prevents lowering per-copy work below use')
        self.refuse(f'SELECT {limits}(1,NULL,0)', '53000', 'active copy prevents lowering total work below use')
        self.refuse(f'BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT {limits}(1,NULL,NULL)', '25001',
                    'snapshot configuration rejects an old transaction snapshot')
        self.check('the worker has no access to the reservation table or administrator setter', self.value(f'''
            SELECT NOT has_table_privilege('budget_a_worker','lake_replication.native_snapshot_reservations','SELECT')
                AND NOT has_function_privilege('budget_a_worker',
                    'lake_replication.assert_native_snapshot_reservation(bigint,bigint,pg_lsn)','EXECUTE')
                AND NOT has_function_privilege('budget_a_worker','{limits}(integer,bigint,bigint)','EXECUTE')'''), 't')

        self.sql('ALTER SUBSCRIPTION budget_b ENABLE')
        self.wait(f'''SELECT total_failures>0 FROM lake_replication.service_status WHERE subscription_id={b}''', 't')
        self.check('contention leaves one copy and no second mirror or receipt', self.value(f'''
            SELECT (SELECT count(*) FROM {status})=1
                AND to_regclass('budget_b_mirror.budget_source_rows') IS NULL
                AND NOT EXISTS(SELECT FROM lake_direct_{b}.stream)'''), 't')
        generation = self.value(f'SELECT generation FROM lake_replication.native_registration WHERE subscription_id={b}')
        forged = self.command(self.sql_args() + ['-U', 'budget_a_worker', '-c',
            f'SELECT {reserve}({b},{generation},pg_backend_pid(),ARRAY[]::oid[],pg_backend_pid())'], required=False)
        self.check('a different native login cannot reserve the second copy', forged.returncode != 0 and
                   '42501:' in forged.stderr, True)

        before_feedback = self.slot_checkpoint('budget_a')
        self.check('terminating the bound exporter succeeds', self.value(
            f'SELECT pg_terminate_backend({reservation["exporter_pid"]},5000)'), 't')
        deadline = time.monotonic() + 75
        while True:
            log = self.command(self.compose + ['exec', '-T', '-u', 'postgres', 'postgres', 'sh', '-ec',
                f'cat "$PGDATA"/lake_replication_logs/lake_replication_db*_{a}_supervisor.log']).stdout
            if 'native snapshot exporter or export boundary was lost' in log:
                self.evidence['exporter_rejection'] = next(
                    line for line in log.splitlines() if 'native snapshot exporter or export boundary was lost' in line)
                break
            if time.monotonic() >= deadline:
                raise AssertionError('the initializer did not reject the terminated exporter')
            time.sleep(.5)
        self.check('initializer rejects the terminated exporter', True, True)
        self.sql('ALTER SUBSCRIPTION budget_a DISABLE')
        self.check('terminated exporter leaves the attempt unpublished', self.value(f'''
            SELECT NOT EXISTS (SELECT FROM lake_direct_{a}.stream)
                AND to_regclass('budget_a_mirror.budget_source_rows') IS NULL'''), 't')
        self.check('terminated exporter leaves feedback unchanged', self.slot_checkpoint('budget_a'), before_feedback)
        self.wait(f'SELECT count(*) FROM {status} WHERE subscription_id={a}', '0')
        self.wait_for_sender('budget_b')
        self.check('second copy takes over the released capacity',
                   self.value('SELECT count(*) FROM budget_b_mirror.budget_source_rows'), '1')
        self.command(self.compose + ['exec', '-T', '-u', 'root', 'postgres', 'unlink', '/tmp/pause-a-copy'])
        self.sql('ALTER SUBSCRIPTION budget_a ENABLE')
        self.wait_for_sender('budget_a')
        self.sql("INSERT INTO budget_source_rows VALUES (2,'after competing snapshots')")
        for name, subscription in (('budget_a', a), ('budget_b', b)):
            self.wait(f'''SELECT NOT EXISTS ((TABLE budget_source_rows EXCEPT ALL TABLE {name}_mirror.budget_source_rows)
                UNION ALL (TABLE {name}_mirror.budget_source_rows EXCEPT ALL TABLE budget_source_rows))''', 't')
            self.wait_feedback(subscription)
        self.check('completed activations release all reservations',
                   self.value('SELECT count(*) FROM lake_replication.native_snapshot_reservations'), '0')
        self.sql('DROP SUBSCRIPTION budget_a; DROP SUBSCRIPTION budget_b')
        self.check('drop leaves no active snapshot reservations', self.value(f'SELECT count(*) FROM {status}'), '0')


if __name__ == '__main__':
    sys.exit(SnapshotBudget().run())
