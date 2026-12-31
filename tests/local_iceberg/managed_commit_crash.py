#!/usr/bin/env python3
"""Kill a disposable PostgreSQL at both publication commits and verify recovery."""
import argparse
from contextlib import closing
import json
import sys

from managed_native import ManagedNative
from session import Session


class CommitCrash(ManagedNative):
    check_monitor = True

    def __init__(self, worker_async_defaults, before_feedback):
        super().__init__()
        self.worker_async_defaults = worker_async_defaults
        self.before_feedback = before_feedback

    def setup(self):
        if self.worker_async_defaults:
            self.sql("ALTER DATABASE capture SET synchronous_commit = off")
            default = self.command(super().sql_args(), input='SHOW synchronous_commit;').stdout.strip()
            self.check('fresh database sessions inherit asynchronous commit', default, 'off')
            self.check('fixture application commits stay synchronous', self.value('SHOW synchronous_commit'), 'on')
        super().setup()

    def sql_args(self):
        args = super().sql_args()
        # Keep fixture source commits synchronous when testing worker defaults.
        options = args.index('exec') + 1
        args[options:options] = ['-e', 'PGOPTIONS=-c synchronous_commit=on']
        return args

    def frontiers(self, subscription):
        return json.loads(self.value(f"""
            SELECT jsonb_build_object(
                'native', (SELECT jsonb_build_object('published',s.published_lsn,
                    'replay',s.replay_lsn,'feedback',r.confirmed_flush_lsn,
                    'commits',s.commits,'publications',s.publications)
                    FROM lake_direct_{subscription}.stream s JOIN pg_replication_slots r USING(slot_name)),
                'journal', (SELECT jsonb_build_object('staged',c.staged_lsn,
                    'published',c.published_lsn,'acknowledged',c.acknowledged_lsn,
                    'feedback',r.confirmed_flush_lsn)
                    FROM lake_replication.checkpoints c
                    JOIN lake_replication.subscriptions s USING(subscription_id)
                    JOIN pg_replication_slots r ON r.slot_name=s.subscription_name
                    WHERE s.subscription_name='local_iceberg'))"""))

    def journal_drained(self):
        self.wait("""SELECT staged_lsn=published_lsn AND published_lsn=acknowledged_lsn
                AND acknowledged_lsn=confirmed_flush_lsn
            FROM lake_replication.checkpoints c JOIN lake_replication.subscriptions s USING(subscription_id)
            JOIN pg_replication_slots r ON r.slot_name=s.subscription_name
            WHERE s.subscription_name='local_iceberg'""", 't')

    def pause_receiver(self):
        # Only the receiver in this private project. The database backend
        # must finish COMMIT while the client cannot read the result.
        supervisor = int(self.value("""SELECT ss.supervisor_pid FROM lake_replication.service_status ss
            JOIN lake_replication.subscriptions s USING(subscription_id)
            WHERE s.subscription_name='local_iceberg'"""))
        self.command(self.compose + ['exec', '-T', '-u', 'postgres', 'postgres', 'python3', '-', str(supervisor)],
                     input="""
import os, signal, sys, time
from pathlib import Path
parent = sys.argv[1]
children = Path(f'/proc/{parent}/task/{parent}/children').read_text().split()
pid, = [int(child) for child in children
        if Path(f'/proc/{child}/exe').readlink().name == 'lake-replication-receiver']
os.kill(pid, signal.SIGSTOP)
for _ in range(100):
    if Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()[0] == 'T':
        break
    time.sleep(0.01)
else:
    raise RuntimeError('receiver did not stop')
""", timeout=10)

    def drop_and_verify(self, subscription):
        self.evidence['scope'] = __doc__
        self.evidence['before_feedback'] = self.before_feedback
        self.evidence['worker_async_defaults'] = self.worker_async_defaults
        self.wait_feedback(subscription)
        self.sql("INSERT INTO a VALUES (8000,'already published')")
        self.wait("SELECT count(*) FROM iceberg_mirror.a WHERE id=8000", '1')
        self.journal_drained()
        before = self.frontiers(subscription)
        self.evidence['before_fault'] = before
        cluster = self.value('SELECT system_identifier FROM pg_control_system()')
        start = self.value('SELECT pg_postmaster_start_time()')
        stream = f'lake_direct_{subscription}.stream'
        self.sql(f"""
            CREATE FUNCTION public.managed_commit_crash_gate() RETURNS trigger
            LANGUAGE plpgsql AS $body$
            BEGIN
                IF current_setting('synchronous_commit') = 'off' THEN
                    RAISE EXCEPTION 'publication inherited asynchronous commit';
                END IF;
                IF TG_NARGS > 0 THEN
                    PERFORM pg_advisory_xact_lock(17703101, TG_ARGV[0]::integer);
                END IF;
                RETURN NULL;
            END
            $body$;
            CREATE CONSTRAINT TRIGGER managed_commit_crash_gate
                AFTER UPDATE ON {stream} DEFERRABLE INITIALLY DEFERRED
                FOR EACH ROW WHEN (OLD.published_lsn IS DISTINCT FROM NEW.published_lsn)
                EXECUTE FUNCTION public.managed_commit_crash_gate('1');
            CREATE CONSTRAINT TRIGGER managed_commit_crash_gate
                AFTER UPDATE ON lake_replication.checkpoint_publication DEFERRABLE INITIALLY DEFERRED
                FOR EACH ROW WHEN (OLD.published_lsn IS DISTINCT FROM NEW.published_lsn)
                EXECUTE FUNCTION public.managed_commit_crash_gate('2');
            CREATE CONSTRAINT TRIGGER managed_commit_crash_gate
                AFTER UPDATE ON lake_replication.checkpoint_ingress DEFERRABLE INITIALLY DEFERRED
                FOR EACH ROW WHEN (OLD.staged_lsn IS DISTINCT FROM NEW.staged_lsn)
                EXECUTE FUNCTION public.managed_commit_crash_gate('3');""")

        with closing(Session(self.sql_args())) as gate:
            gate.query('SELECT pg_advisory_lock(17703101,1); SELECT pg_advisory_lock(17703101,2)')
            if self.before_feedback:
                gate.query('SELECT pg_advisory_lock(17703101,3)')
            xid = self.value("""BEGIN;
                UPDATE native_source SET note='crash replay' WHERE id=1;
                INSERT INTO native_source VALUES (8001,'crash replay');
                UPDATE a SET note='crash replay' WHERE id=1;
                INSERT INTO b VALUES (8001,'crash replay');
                SELECT pg_current_xact_id()::xid;
                COMMIT""")
            if self.before_feedback:
                self.wait("""SELECT count(*) FROM pg_locks WHERE locktype='advisory'
                    AND classid=17703101 AND objid=3 AND NOT granted""", '1')
                self.pause_receiver()
                gate.query('SELECT pg_advisory_unlock(17703101,3)')
            self.wait("""SELECT count(*) FROM pg_locks WHERE locktype='advisory'
                AND classid=17703101 AND objid IN (1,2) AND NOT granted""", '2')
            journal = f"""SELECT t.transaction_id,t.end_lsn,t.state FROM lake_replication.transactions t
                JOIN lake_replication.subscriptions s USING(subscription_id)
                WHERE s.subscription_name='local_iceberg' AND t.xid={int(xid)}"""
            if not self.before_feedback:
                self.wait(f"""SELECT EXISTS (SELECT FROM ({journal}) t
                    JOIN pg_replication_slots r ON r.slot_name='local_iceberg' AND r.confirmed_flush_lsn>=t.end_lsn
                    JOIN lake_replication.checkpoints c ON c.staged_lsn=t.end_lsn
                    WHERE c.acknowledged_lsn=t.end_lsn AND t.state='staged')""", 't')
            transaction, end, _ = self.value(journal).split('|')
            pending = self.frontiers(subscription)
            self.evidence['at_crash'] = pending
            self.check('native pre-commit crash leaves receipt and feedback unchanged', pending['native'], before['native'])
            if self.before_feedback:
                self.check('durable journal entry precedes feedback', pending['journal'],
                           dict(before['journal'], staged=end))
            else:
                self.check('journal acknowledges the staged transaction before publication', pending['journal'],
                           dict(staged=end, published=before['journal']['published'], acknowledged=end, feedback=end))
            self.check('uncommitted publications are invisible to a fresh reader', self.value("""
                SELECT (SELECT count(*) FROM native_mirror.native_source WHERE id=8001) = 0
                   AND (SELECT count(*) FROM iceberg_mirror.b WHERE id=8001) = 0"""), 't')
            self.command(self.compose + ['kill', '-s', 'SIGKILL', 'postgres'], timeout=30)

        self.command(self.compose + ['start', 'postgres'], timeout=30)
        self.wait('SELECT 1', '1')
        self.check('original database has a new postmaster', self.value('SELECT pg_postmaster_start_time()') != start, True)
        self.check('cluster identity survived PostgreSQL crash', self.value('SELECT system_identifier FROM pg_control_system()'), cluster)
        logs = self.command(self.compose + ['logs', '--no-color', 'postgres']).stdout
        self.check('PostgreSQL reports crash recovery', 'automatic recovery in progress' in logs, True)
        self.native_equal()
        self.wait_feedback(subscription)
        if self.before_feedback:
            self.wait(f"SELECT state FROM ({journal}) t", 'published')
        else:
            self.journal_drained()
        self.equal()
        recovered = self.frontiers(subscription)
        self.evidence['recovered'] = recovered
        self.check('native publishes the interrupted source commit once and then acknowledges it', recovered['native'],
                   dict(published=end, replay=end, feedback=end,
                        commits=before['native']['commits'] + 1, publications=before['native']['publications'] + 1))
        self.check('journal published the original durable journal entry', self.value(journal),
                   f'{transaction}|{end}|published')
        if self.before_feedback:
            # A receiver restarting at staged_lsn can record the next
            # acknowledgement on the subsequent source commit.
            self.check('journal publication resumes from durable staging',
                       [recovered['journal'][k] for k in ('staged', 'published')], [end, end])
        else:
            self.check('journal positions converged at the recovered commit', recovered['journal'],
                       dict(staged=end, published=end, acknowledged=end, feedback=end))
        self.sql(f"""
            DROP TRIGGER managed_commit_crash_gate ON {stream};
            DROP TRIGGER managed_commit_crash_gate ON lake_replication.checkpoint_publication;
            DROP TRIGGER managed_commit_crash_gate ON lake_replication.checkpoint_ingress;
            DROP FUNCTION public.managed_commit_crash_gate();
            INSERT INTO native_source VALUES (8002,'after crash');
            INSERT INTO a VALUES (8002,'after crash');""")
        self.native_equal()
        self.wait_feedback(subscription)
        self.wait("SELECT count(*) FROM iceberg_mirror.a WHERE id=8002", '1')
        self.journal_drained()
        self.equal()
        super().drop_and_verify(subscription)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--worker-async-defaults', action='store_true')
    parser.add_argument('--before-feedback', action='store_true')
    sys.exit(CommitCrash(**vars(parser.parse_args())).run())
