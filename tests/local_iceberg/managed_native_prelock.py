#!/usr/bin/env python3
"""Compare managed native class-101 prelocking against the same-image control."""
import argparse
import json
import sys

from managed_grouped_benchmark import ManagedBaseline, ROOT
from session import Session


class ManagedPrelock(ManagedBaseline):
    def __init__(self, args):
        super().__init__(args.strategy, args.transactions, .125, 20)
        self.enabled = args.prelock
        self.contention_check = args.contention_check
        self.evidence.update(scope=__doc__, selective_prelock=self.enabled)

    def start_subscription(self):
        super().start_subscription()
        marker = json.loads(self.command(self.compose + ['exec', '-T', 'postgres', 'cat',
            '/usr/share/pg_lake/lake-direct-prelock-prototype.json']).stdout)
        table_hash, = (entry.split()[0] for entry in self.evidence['native_runtime_library_sha256']
                       if entry.split()[-1].endswith('/pg_lake_table.so'))
        self.check('prelock overlay matches the installed library', table_hash, marker['library_after_sha256'])
        self.evidence['native_prelock_runtime'] = marker
        if self.enabled:
            scope = f'lake_direct_{self.subscription}'
            self.sql('ALTER SUBSCRIPTION managed_native DISABLE')
            self.wait("SELECT NOT active FROM pg_replication_slots WHERE slot_name='managed_native'", 't')
            self.command(self.sql_args() + ['-v', f'control_schema={scope}', '-v',
                f'subscription_id={self.subscription}'],
                input=(ROOT / 'experiments/wal_direct/prelock/managed.sql').read_text())
            self.check('the authenticated worker has no access to the locking bridge or apply helper', self.value(f'''
                SELECT NOT has_function_privilege('native_worker','{scope}.lock_target(regclass)','EXECUTE')
                   AND NOT has_function_privilege('native_worker','{scope}.apply_payload(jsonb)','EXECUTE')
                   AND NOT has_function_privilege('native_worker','{scope}.prelock_apply_payload(jsonb)','EXECUTE')'''), 't')
            self.sql('ALTER SUBSCRIPTION managed_native ENABLE')
            self.wait("SELECT active FROM pg_replication_slots WHERE slot_name='managed_native'", 't')

    def frontier(self):
        commits = super().frontier()
        lock_waits = json.loads(self.value('''SELECT coalesce(json_agg(json_build_object(
            'pid', l.pid, 'table_oid', l.objid, 'granted', l.granted, 'waitstart', l.waitstart,
            'wait_seconds', extract(epoch FROM clock_timestamp()-l.waitstart),
            'blockers', pg_blocking_pids(l.pid))), '[]'::json)
            FROM pg_locks l WHERE locktype='advisory' AND objsubid=101
              AND objid IN ('iceberg_mirror.a'::regclass,'iceberg_mirror.b'::regclass)'''))
        self.progress_samples[-1]['class_101_observations'] = lock_waits
        return commits

    def verify_contention_rollback(self):
        scope = f'lake_direct_{self.subscription}'
        before = self.value(f'SELECT row_to_json(s) FROM {self.stream} s')
        upper, lower = map(int, self.value('''SELECT greatest(a,b)||'|'||least(a,b) FROM (
            SELECT 'iceberg_mirror.a'::regclass::oid AS a,'iceberg_mirror.b'::regclass::oid AS b) t''').split('|'))
        blocker = Session(self.sql_args())
        try:
            blocker_pid = int(blocker.query('SELECT pg_backend_pid()')[0])
            blocker.query(f'BEGIN; SELECT {scope}.lock_target({upper}::regclass)')
            self.sql("BEGIN; UPDATE public.b SET note='after cancellation' WHERE id=0; "
                     "UPDATE public.a SET note='after cancellation' WHERE id=0; COMMIT")
            blocked = f'''FROM pg_locks w WHERE w.locktype='advisory' AND w.objsubid=101
                AND w.objid={upper} AND NOT w.granted AND {blocker_pid}=ANY(pg_blocking_pids(w.pid))'''
            self.wait('SELECT EXISTS (SELECT ' + blocked + ')', 't')
            waiting_pid = int(self.value('SELECT w.pid ' + blocked))
            self.check('publisher already holds the lower target OID lock', self.value(f'''
                SELECT EXISTS (SELECT FROM pg_locks WHERE locktype='advisory' AND objsubid=101
                    AND pid={waiting_pid} AND objid={lower} AND granted)'''), 't')
            self.check('class-101 wait precedes mirror mutation', self.value("SELECT note FROM iceberg_mirror.a WHERE id=0"),
                       'warmup')
            self.check('the waiting publication has not changed its receipt', self.value(
                f'SELECT row_to_json(s) FROM {self.stream} s'), before)
            self.check('publisher query receives cancellation', self.value(f'SELECT pg_cancel_backend({waiting_pid})'), 't')
            self.wait(f'''SELECT NOT EXISTS (SELECT FROM pg_locks WHERE pid={waiting_pid}
                AND locktype='advisory' AND objsubid=101)''', 't')
            self.check('cancelled publication has not changed its receipt', self.value(
                f'SELECT row_to_json(s) FROM {self.stream} s'), before)
            self.check('cancel leaves feedback at the prior durable floor', self.value(f'''
                SELECT confirmed_flush_lsn=replay_lsn AND replay_lsn=published_lsn
                FROM {self.stream} JOIN pg_replication_slots USING(slot_name)'''), 't')
            blocker.query('ROLLBACK')
        finally:
            blocker.close()
        self.wait(f'SELECT commits FROM {self.stream}', '2')
        self.wait_feedback(self.subscription)
        self.equal()
        generation = self.value(f'SELECT generation FROM lake_replication.native_registration WHERE subscription_id={self.subscription}')
        self.sql('ALTER SUBSCRIPTION managed_native DISABLE')
        self.wait("SELECT NOT active FROM pg_replication_slots WHERE slot_name='managed_native'", 't')
        query = f"SELECT set_config('lake_replication.native_generation','{generation}',false); " \
                f"SELECT {scope}.publish(NULL,NULL,NULL,'[]'::jsonb,1)"
        stale = self.command(self.sql_args() + ['-U', 'native_worker', '-c', query], required=False)
        self.check('obsolete worker is rejected before lock acquisition',
                   stale.returncode != 0 and '42501:' in stale.stderr, True)
        self.sql('ALTER SUBSCRIPTION managed_native ENABLE')

    def exercise(self):
        if self.contention_check:
            self.setup()
            self.start_subscription()
            self.wait_initial_copy()
            self.verify_contention_rollback()
        else:
            super().exercise()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--prelock', action='store_true')
    parser.add_argument('--contention-check', action='store_true')
    parser.add_argument('--strategy', choices=('ordered','grouped'), default='ordered')
    parser.add_argument('--transactions', type=int, choices=(320,7200), default=7200)
    args = parser.parse_args()
    if args.contention_check and not args.prelock:
        parser.error('--contention-check requires --prelock')
    return ManagedPrelock(args).run()


if __name__ == '__main__':
    sys.exit(main())
