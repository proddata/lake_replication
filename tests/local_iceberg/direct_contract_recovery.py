#!/usr/bin/env python3
"""Native direct publication recovery and actual logical-slot feedback.

Use the pinned local Compose images from the private WAL direct fixture. The
pg_lake runtime must include the lab crash points. Evidence goes under
.qualification in the fixture worktree.
"""
import hashlib
import json
import re
import subprocess
import sys
import time
from contextlib import contextmanager
from datetime import datetime, timezone

from wal_direct import DirectProbe
from session import Session


class RecoveryContract(DirectProbe):
    def progress(self, phase):
        observed = json.loads(self.value("""
            SELECT json_build_object(
                'published', s.published_lsn, 'replay', s.replay_lsn,
                'feedback', r.confirmed_flush_lsn, 'restart', r.restart_lsn,
                'commits', s.commits, 'publications', s.publications,
                'active', r.active,
                'safe', r.confirmed_flush_lsn <= coalesce(s.replay_lsn, s.published_lsn)
                        AND coalesce(s.replay_lsn, s.published_lsn) <= s.published_lsn)
            FROM lake_direct.stream s JOIN pg_replication_slots r USING (slot_name)
        """))
        self.evidence.setdefault('progress', {})[phase] = observed
        self.check(f'{phase}: slot feedback is within recoverable history', observed['safe'], True)
        return observed

    def fingerprints(self, schema):
        result = {}
        for table in ('a', 'b'):
            rows = self.value(f"""
                SELECT coalesce(jsonb_agg(to_jsonb(t) ORDER BY id, to_jsonb(t)), '[]')
                FROM {schema}.{table} AS t
            """)
            result[table] = {'rows': len(json.loads(rows)),
                             'sha256': hashlib.sha256(rows.encode()).hexdigest()}
        return result

    def compare(self, phase):
        source = self.fingerprints('public')
        mirror = self.fingerprints('iceberg_mirror')
        self.evidence.setdefault('comparisons', {})[phase] = {'source': source, 'mirror': mirror}
        self.check(f'{phase}: independently read source and mirror rows match', mirror, source)

    def finite_worker(self, name, *, required=True, **settings):
        result = self.command(self.worker(**settings), required=False, timeout=120)
        (self.output / f'{name}.log').write_text(result.stdout + result.stderr)
        self.check(f'{name}: worker exits as expected', result.returncode == 0, required)
        return result.stderr

    @contextmanager
    def live_worker(self, name, **settings):
        path = self.output / f'{name}.log'
        with path.open('w') as log:
            command = self.worker(LAKE_DIRECT_MAX_COMMITS='100', **settings)
            process = subprocess.Popen(command, stdout=log, stderr=log, text=True)
            try:
                self.wait_log(process, path, r'direct_started pid=(\d+)')
                yield process, path
            finally:
                if process.poll() is None:
                    match = re.search(r'direct_started pid=(\d+)', path.read_text())
                    if match:
                        self.command(self.compose + ['exec', '-T', 'postgres', 'kill',
                                                     '-KILL', match[1]], required=False)
                    else:
                        process.kill()
                    process.wait(timeout=15)
        self.wait("SELECT active FROM pg_replication_slots WHERE slot_name='wal_direct_slot'", 'f')

    @staticmethod
    def wait_log(process, path, expression, predicate=lambda match: True):
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            contents = path.read_text()
            for match in re.finditer(expression, contents):
                if predicate(match):
                    return match
            if process.poll() is not None:
                break
            time.sleep(0.05)
        raise RuntimeError(f'{path.name}: missing {expression!r}: {path.read_text()[-3000:]}')

    def wait_feedback(self, target):
        self.wait("SELECT confirmed_flush_lsn::text FROM pg_replication_slots "
                  "WHERE slot_name='wal_direct_slot'", target)

    def resume(self, phase, marker, before, outstanding):
        with self.live_worker(f'{phase}-restart', LAKE_DIRECT_PUBLISH_INTERVAL_MS='20'):
            self.sql(f"INSERT INTO b VALUES ({marker}, 'restart marker')")
            self.wait(f'SELECT count(*) FROM iceberg_mirror.b WHERE id={marker}', '1')
            self.wait_feedback(self.state())
            final = self.progress(f'{phase}-recovered')
        self.check(f'{phase}: restart publishes each outstanding source commit once',
                   final['commits'] - before['commits'], outstanding)
        self.compare(f'{phase}-recovered')

    def crash_boundary(self, phase, point, marker, *, committed):
        self.sql('CHECKPOINT')
        before = self.progress(f'{phase}-before')
        mirrors_before = self.fingerprints('iceberg_mirror')
        self.sql(f"""BEGIN;
            UPDATE a SET id=id+100,note='{phase} a';
            UPDATE b SET id=id+100,note='{phase} b';
            INSERT INTO a VALUES ({marker}, '{phase} marker', '{{}}');
            COMMIT
        """)
        started = datetime.now(timezone.utc).isoformat()
        # A lost COMMIT reply is reconciled from the durable receipt on reconnect.
        # A repeated precommit crash instead exhausts the reconnect budget.
        error = self.finite_worker(phase, required=committed, LAKE_DIRECT_CRASH_POINT=point)
        if committed:
            self.check(f'{phase}: worker reconnects after losing the publication reply',
                       'direct_reconnect attempt=1 cause=publication connection lost' in error, True)
        self.wait('SELECT 1', '1')
        logs = self.command(self.compose + ['logs', '--no-color', '--since', started, 'postgres'])
        messages = logs.stdout + logs.stderr
        (self.output / f'{phase}-server.log').write_text(messages)
        self.check(f'{phase}: publication backend crashed',
                   'was terminated by signal 9' in messages, True)
        after = self.progress(f'{phase}-crash')
        if committed:
            self.wait_feedback(after['published'])
            after = self.progress(f'{phase}-reconciled')
            self.check(f'{phase}: feedback reaches the recovered publication',
                       after['feedback'], after['published'])
        else:
            # PostgreSQL may restore an earlier slot checkpoint after a crash.
            self.check(f'{phase}: feedback did not advance across crash',
                       self.value(f"SELECT '{after['feedback']}'::pg_lsn <= '{before['feedback']}'::pg_lsn"), 't')
        self.check(f'{phase}: source commit counted exactly once if durable',
                   after['commits'] - before['commits'], int(committed))
        self.check(f'{phase}: published position follows the COMMIT outcome',
                   after['published'] != before['published'], committed)
        self.check(f'{phase}: publication count follows the COMMIT outcome',
                   after['publications'] - before['publications'], int(committed))
        if committed:
            self.compare(f'{phase}-committed')
        else:
            self.check(f'{phase}: all mirror changes rolled back',
                       self.fingerprints('iceberg_mirror'), mirrors_before)
        self.resume(phase, marker + 1, after, 1 if committed else 2)

    def restart_before_feedback(self):
        phase = 'restart-before-feedback'
        before = self.progress(f'{phase}-before')
        self.sql("""BEGIN;
            TRUNCATE a,b;
            INSERT INTO a VALUES (1, 'after truncate', '{"data":42}');
            INSERT INTO b VALUES (2, 'after truncate');
            COMMIT
        """)
        error = self.finite_worker(phase, required=False, LAKE_DIRECT_EXIT_BEFORE_FEEDBACK='1')
        self.check(f'{phase}: worker confirms publication before exit',
                   'injected exit after publication before feedback' in error, True)
        after = self.progress(f'{phase}-stopped')
        self.check(f'{phase}: published position advances while feedback stays put',
                   (after['published'] != before['published'], after['feedback']),
                   (True, before['feedback']))
        self.check(f'{phase}: TRUNCATE commits once', after['commits'] - before['commits'], 1)
        self.compare(f'{phase}-truncated')
        with self.live_worker(f'{phase}-feedback-only', LAKE_DIRECT_PUBLISH_INTERVAL_MS='20'):
            self.wait_feedback(after['published'])
            restarted = self.progress(f'{phase}-feedback-only')
            self.check(f'{phase}: feedback resumes before another source commit',
                       restarted['commits'], after['commits'])
        self.resume(phase, 3, after, 1)

    def interrupted_spill(self):
        settings = dict(LAKE_DIRECT_STREAMING='1', LAKE_DIRECT_DEBUG_STREAMING='1',
                        LAKE_DIRECT_CHUNK_BYTES='262144')
        session = Session(self.sql_args())
        try:
            with self.live_worker('interleaved', **settings) as (process, path):
                before = self.progress('interleaved-before')
                xid = session.query('BEGIN; SELECT pg_current_xact_id()::xid::text')[0]
                spill = rf'direct_spilled xid={int(xid)} rows=(\d+) bytes=(\d+)'
                for savepoint, first, expected in [('parent', 1000, 90),
                                                   ('child', 2000, 210),
                                                   ('grandchild', 3000, 330)]:
                    session.query(f"""
                        SAVEPOINT {savepoint};
                        INSERT INTO b SELECT i,repeat(md5(i::text),32)
                        FROM generate_series({first}, {first + 119}) i
                    """)
                    self.wait_log(process, path, spill, lambda match: int(match[1]) >= expected)
                session.query('RELEASE grandchild; ROLLBACK TO child; RELEASE child')
                self.sql("BEGIN; INSERT INTO a VALUES (10,'short commit','{}'); "
                         "INSERT INTO b VALUES (10,'short commit'); COMMIT")
                self.wait('SELECT count(*) FROM iceberg_mirror.a WHERE id=10', '1')
                held = self.progress('interleaved-short-committed')
                self.check('interleaved: short commit advances publication',
                           held['commits'] - before['commits'], 1)
                self.check('interleaved: long transaction holds both replay and feedback',
                           [held['replay'], held['feedback']], [before['published']] * 2)
                self.check('interleaved: spilled rows stay invisible until commit', self.value(
                    'SELECT count(*) FROM iceberg_mirror.b WHERE id >= 1000'), '0')
            interrupted = self.progress('interleaved-interrupted')
            self.check('interleaved: spill interruption preserves the durable frontiers',
                       [interrupted[key] for key in ('published', 'replay', 'feedback')],
                       [held[key] for key in ('published', 'replay', 'feedback')])
            with self.live_worker('interleaved-restart', **settings) as (process, path):
                self.wait_log(process, path, r'stale_files_removed=[1-9]\d*')
                self.wait_log(process, path, spill, lambda match: int(match[1]) >= 90)
                session.query("INSERT INTO b VALUES (1500,'after child rollback'); COMMIT")
                self.wait('SELECT count(*) FROM iceberg_mirror.b WHERE id=1500', '1')
                recovered_lsn = self.state()
                self.wait_feedback(recovered_lsn)
                recovered = self.progress('interleaved-recovered')
            self.check('interleaved: only the long commit publishes after restart',
                       recovered['commits'] - held['commits'], 1)
            self.check('interleaved: replay floor reaches the final publication',
                       recovered['replay'], recovered_lsn)
            self.check('interleaved: the parent and post-rollback rows survive', self.value(
                'SELECT count(*) FROM iceberg_mirror.b WHERE id BETWEEN 1000 AND 1500'), '121')
            self.check('interleaved: released grandchild and child rows roll back', self.value(
                'SELECT count(*) FROM iceberg_mirror.b WHERE id >= 2000'), '0')
            self.compare('interleaved-recovered')
        finally:
            session.close()

    def asynchronous_role(self):
        self.sql("""
            CREATE ROLE direct_async LOGIN SUPERUSER;
            ALTER ROLE direct_async SET synchronous_commit = off;
            CREATE FUNCTION lake_direct.contract_observe_durability() RETURNS trigger
            LANGUAGE plpgsql AS $$ BEGIN
                IF NEW.published_lsn IS DISTINCT FROM OLD.published_lsn THEN
                    RAISE LOG 'direct contract publication synchronous_commit=%',
                              current_setting('synchronous_commit');
                END IF;
                IF NEW.replay_lsn IS DISTINCT FROM OLD.replay_lsn THEN
                    RAISE LOG 'direct contract replay synchronous_commit=%',
                              current_setting('synchronous_commit');
                END IF;
                RETURN NEW;
            END $$;
            CREATE TRIGGER contract_observe_durability BEFORE UPDATE ON lake_direct.stream
                FOR EACH ROW EXECUTE FUNCTION lake_direct.contract_observe_durability();
        """)
        args = self.sql_args()
        args[args.index('-U') + 1] = 'direct_async'
        default = self.command(args, input='SHOW synchronous_commit').stdout.strip()
        self.check('asynchronous role: client starts with synchronous_commit=off', default, 'off')
        observations = {}
        for mode, marker in [('ordinary', 1900), ('streamed', 1901)]:
            phase = f'async-{mode}'
            before = self.progress(f'{phase}-before')
            self.sql(f"INSERT INTO b VALUES ({marker},'{phase}')")
            started = datetime.now(timezone.utc).isoformat()
            settings = dict(LAKE_DIRECT_USER='direct_async')
            if mode == 'streamed':
                settings.update(LAKE_DIRECT_STREAMING='1', LAKE_DIRECT_DEBUG_STREAMING='1')
            result = self.command(self.worker(**settings), required=False, timeout=120)
            (self.output / f'{phase}.log').write_text(result.stdout + result.stderr)
            logs = self.command(self.compose + ['logs', '--no-color', '--since', started, 'postgres'])
            messages = logs.stdout + logs.stderr
            (self.output / f'{phase}-server.log').write_text(messages)
            settings_at_write = re.findall(
                r'direct contract (publication|replay) synchronous_commit=(\w+)', messages)
            after = self.progress(f'{phase}-worker-exit')
            observations[mode] = dict(settings_at_write=settings_at_write,
                                      worker_returncode=result.returncode)
            if result.returncode == 0:
                self.wait_feedback(after['published'])
                self.progress(f'{phase}-acknowledged')
                self.compare(f'{phase}-acknowledged')
                expected = {'publication', 'replay'}
                self.check(f'{phase}: saw the settings at each progress write',
                           sorted(set(kind for kind, _ in settings_at_write)), sorted(expected))
            else:
                self.check(f'{phase}: worker explicitly rejects the asynchronous default',
                           'synchronous_commit' in result.stderr, True)
                self.check(f'{phase}: refusal preserves publication and confirmed slot feedback',
                           (after['published'], after['feedback']),
                           (before['published'], before['feedback']))
                settings['LAKE_DIRECT_USER'] = 'postgres'
                self.finite_worker(f'{phase}-recovery', **settings)
                self.wait_feedback(self.state())
                self.compare(f'{phase}-recovery')
        self.evidence['async_role'] = observations
        unsafe = [f'{mode}/{kind}' for mode, observation in observations.items()
                  for kind, value in observation['settings_at_write'] if value == 'off']
        self.check('asynchronous role: progress writes and WAL feedback require durable commits',
                   unsafe, [])

    def exercise(self):
        self.evidence.update(scope=__doc__, unqualified=['power loss', 'managed lifecycle'])
        self.bootstrap()
        self.sql("BEGIN; INSERT INTO a VALUES (1, 'original', '{}'); "
                 "INSERT INTO b VALUES (1, 'original'); COMMIT")
        self.finite_worker('seed')
        self.wait_feedback(self.state())
        self.compare('seed')
        self.crash_boundary('precommit-crash', 'after_upload_completion', 500,
                            committed=False)
        self.crash_boundary('commit-reply-lost', 'after_commit', 700, committed=True)
        self.restart_before_feedback()
        self.interrupted_spill()
        self.journal_empty()
        self.asynchronous_role()


if __name__ == '__main__':
    sys.exit(RecoveryContract().run())
