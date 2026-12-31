#!/usr/bin/env python3
"""Exercise private managed streaming and replay-floor feedback on the installed Iceberg path."""
from contextlib import closing, contextmanager
import json
import re
import subprocess
import sys
import time

from managed_native import ManagedNative
from session import Session


class ManagedStreaming(ManagedNative):
    check_monitor = True
    spill_root = '/tmp/managed-native-streaming'

    def provenance(self):
        super().provenance()
        self.evidence['scope'] = __doc__
        self.evidence['unqualified'].extend(['automatic streaming dispatch', 'crash recovery of abandoned reservations'])

    def stop_and_verify(self):
        subscription = int(self.value("""
            SELECT subscription_id FROM lake_replication.native_registration WHERE slot_name='managed_native'
        """))
        self.stop_native()
        self.wait_feedback(subscription)
        scope = f'lake_direct_{subscription}'
        self.sql("ALTER ROLE local_source IN DATABASE capture SET logical_decoding_work_mem='64kB'")
        self.command(self.container + ['mkdir', '-m', '0700', self.spill_root,
                                       self.spill_root + '/data', self.spill_root + '/registry'])
        launches = self.supervisor_starts(subscription)
        with closing(Session(self.sql_args())) as dispatch:
            # The launcher starts its scan with an UPDATE of subscriptions.
            # SHARE mode holds dispatch while allowing the worker's row-level fences.
            dispatch.query("BEGIN; SET LOCAL lock_timeout='5s'; LOCK TABLE lake_replication.subscriptions IN SHARE MODE")
            try:
                generation = int(self.value(f"""
                    BEGIN;
                    UPDATE lake_replication.service_status SET desired_state='running'
                    WHERE subscription_id={subscription};
                    UPDATE lake_replication.worker_launch_config SET desired_state='running',
                        config_generation=config_generation+1 WHERE subscription_id={subscription}
                        RETURNING config_generation;
                    COMMIT
                """))
                streaming_calls = (f'{scope}.stream_begin(pg_lsn)', f'{scope}.stream_apply(jsonb)',
                    f'{scope}.stream_finish(pg_lsn,pg_lsn,pg_lsn,bigint,bigint,bigint,text)',
                    f'{scope}.stream_advance(pg_lsn)')
                calls = ', '.join(f"('{call}')" for call in streaming_calls)
                self.check('private streaming calls require explicit grants', self.value(f"""
                    SELECT count(*) FROM (VALUES {calls}) f(signature)
                    WHERE has_function_privilege('native_worker',signature,'EXECUTE')
                """), '0')
                self.sql(f"GRANT EXECUTE ON FUNCTION {', '.join(streaming_calls)} TO native_worker")
                self.exercise_streaming(subscription, scope, generation)
                self.check('launcher stays held back during private streaming', self.supervisor_starts(subscription), launches)
            finally:
                # Stop the manual generation before dispatch can see it. This
                # follows the same generation fence as an operator DISABLE.
                self.sql("SET statement_timeout='10s'; ALTER SUBSCRIPTION managed_native DISABLE")
                dispatch.query('ROLLBACK')
        super().stop_and_verify()

    @property
    def container(self):
        return self.compose + ['exec', '-T', '-u', 'postgres', 'postgres']

    @contextmanager
    def stream_worker(self, name, scope, generation, commits, *, exit_before_feedback=False,
                      extent_bytes=None, expect_extent_failure=False, refuse_headroom=None,
                      exhausted_resource=None, min_free_bytes=None):
        settings = dict(LAKE_DIRECT_EXPERIMENT='1', LAKE_DIRECT_ADDRESS='127.0.0.1:5432',
                        LAKE_DIRECT_DATABASE='capture', LAKE_DIRECT_USER='native_worker',
                        LAKE_DIRECT_SOURCE_USER='local_source', LAKE_PUBLICATION_MODE='native',
                        LAKE_DIRECT_STREAMING='1', LAKE_DIRECT_DEBUG_STREAMING='0',
                        LAKE_DIRECT_CONTROL_SCHEMA=scope, LAKE_CONFIG_GENERATION=str(generation),
                        LAKE_DIRECT_MAX_COMMITS=str(commits), LAKE_DIRECT_CHUNK_BYTES='262144',
                        LAKE_DIRECT_SPILL_DIRECTORY=self.spill_root + '/data',
                        LAKE_DIRECT_SPILL_REGISTRY=self.spill_root + '/registry')
        if min_free_bytes is not None:
            settings['LAKE_DIRECT_MIN_FREE_BYTES'] = str(min_free_bytes)
        if refuse_headroom is not None:
            settings['LAKE_DIRECT_MIN_FREE_BYTES'] = str(refuse_headroom)
        if extent_bytes is not None:
            settings['LAKE_DIRECT_EXTENT_BYTES'] = str(extent_bytes)
        if exit_before_feedback:
            settings['LAKE_DIRECT_EXIT_BEFORE_FEEDBACK'] = '1'
        path = self.output / (name + '.log')
        pidfile = self.spill_root + '/' + name + '.pid'
        with path.open('w') as log:
            process = subprocess.Popen(self.container + ['env', *[f'{k}={v}' for k, v in settings.items()],
                'sh', '-ec', 'echo "$$" > "$1"; shift; exec "$@"', name, pidfile,
                '/usr/local/bin/lake-replication-direct'], stdout=log, stderr=log)
            try:
                yield process, path
                code = process.wait(timeout=90)
                if refuse_headroom is not None:
                    self.check(name + ' blocks enrollment before replication starts',
                               (code, 'spill filesystem byte headroom exceeded' in path.read_text(),
                                'direct_started' in path.read_text()), (1, True, False))
                elif exhausted_resource:
                    reason = f'spill filesystem {exhausted_resource} headroom exceeded'
                    self.check(name + ' stops on depleted filesystem headroom',
                               (code, reason in path.read_text()), (1, True))
                elif expect_extent_failure:
                    self.check(name + ' refuses a write beyond the reserved extent',
                               (code, 'spill write exceeds reserved extent' in path.read_text()), (1, True))
                elif exit_before_feedback:
                    self.check(name + ' exits after publication before feedback',
                               (code, 'injected exit after publication before feedback' in path.read_text()), (1, True))
                else:
                    self.check(name + ' exits cleanly', code, 0)
            finally:
                if process.poll() is None:
                    self.command(self.container + ['sh', '-ec',
                        'if test -s "$1"; then kill -TERM "$(cat "$1")" 2>/dev/null || :; fi', name, pidfile])
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=5)

    def progress(self, scope, phase):
        sample = json.loads(self.value(f"""
            SELECT json_build_object('published',s.published_lsn,'replay',coalesce(s.replay_lsn,s.published_lsn),
                'feedback',r.confirmed_flush_lsn,'commits',s.commits,'publications',s.publications,
                'chunks',s.last_large_chunks,'safe',r.restart_lsn<=coalesce(s.replay_lsn,s.published_lsn)
                    AND r.confirmed_flush_lsn<=coalesce(s.replay_lsn,s.published_lsn)
                    AND coalesce(s.replay_lsn,s.published_lsn)<=s.published_lsn)
            FROM {scope}.stream s JOIN pg_replication_slots r USING(slot_name)
        """))
        self.evidence.setdefault('streaming_progress', {})[phase] = sample
        self.check(phase + ' keeps slot history and feedback within the replay floor', sample['safe'], True)
        return sample

    @staticmethod
    def wait_spill(process, path, xid):
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            contents = path.read_text()
            if re.search(rf'direct_spilled xid={xid} rows=[1-9]\d* bytes=[1-9]\d*', contents):
                return
            if process.poll() is not None:
                break
            time.sleep(0.1)
        raise RuntimeError(f'worker did not spill uncommitted transaction {xid}: {path.read_text()[-3000:]}')

    def exercise_streaming(self, subscription, scope, generation):
        self.stream_interleaved(subscription, scope, generation)
        self.recover_before_feedback(subscription, scope, generation)

    def stream_interleaved(self, subscription, scope, generation):
        baseline = self.progress(scope, 'before streaming')
        with self.stream_worker('managed-interleaved', scope, generation, 2) as (process, path):
            with closing(Session(self.sql_args())) as writer:
                xid, = writer.query('BEGIN; SELECT pg_current_xact_id()::xid::text')
                writer.query("""INSERT INTO native_source
                    SELECT i,repeat(md5(i::text),32) FROM generate_series(1000,2023) i""")
                self.wait_spill(process, path, int(xid))
                self.sql("INSERT INTO native_source VALUES (3000,'short commit')")
                self.wait('SELECT count(*) FROM native_mirror.native_source WHERE id=3000', '1')
                held = self.progress(scope, 'after short commit')
                self.check('the short commit publishes once and advances the published position',
                           (held['commits'] - baseline['commits'], held['publications'] - baseline['publications'],
                            held['published'] != baseline['published']), (1, 1, True))
                self.check('the open transaction pins the replay floor and slot feedback',
                           (held['replay'], held['feedback']), (baseline['published'], baseline['published']))
                self.check('spilled rows stay invisible before commit', self.value('''
                    SELECT count(*) FROM native_mirror.native_source WHERE id BETWEEN 1000 AND 2023
                '''), '0')
                writer.query('COMMIT')
        self.wait_feedback(subscription)
        final = self.progress(scope, 'after long commit')
        self.check('the long transaction publishes multiple chunks in one commit',
                   (final['commits'] - held['commits'], final['publications'] - held['publications'],
                    final['chunks'] > 1), (1, 1, True))
        self.check('feedback and replay reach the new publication when the open transaction closes',
                   (final['replay'], final['feedback']), (final['published'], final['published']))
        self.native_equal()
        self.check('both source transactions appear in the mirror',
                   self.value('SELECT count(*) FROM native_mirror.native_source WHERE id>=1000'), '1025')

    def recover_before_feedback(self, subscription, scope, generation):
        baseline = self.progress(scope, 'before injected exit')
        with closing(Session(self.sql_args())) as writer:
            with self.stream_worker('managed-exit', scope, generation, 1,
                                    exit_before_feedback=True) as (process, path):
                xid, = writer.query('BEGIN; SELECT pg_current_xact_id()::xid::text')
                writer.query("""INSERT INTO native_source
                    SELECT i,repeat(md5(i::text),32) FROM generate_series(4000,4511) i""")
                self.wait_spill(process, path, int(xid))
                self.sql("INSERT INTO native_source VALUES (5000,'durable before exit')")
            held = self.progress(scope, 'after injected exit')
            self.check('durable short receipt survives exit with no feedback advance',
                       (held['commits'] - baseline['commits'], held['published'] != baseline['published'],
                        held['replay'], held['feedback']), (1, True, baseline['published'], baseline['published']))
            self.wait("SELECT NOT active FROM pg_replication_slots WHERE slot_name='managed_native'", 't')
            with self.stream_worker('managed-replay', scope, generation, 1) as (process, path):
                self.wait_spill(process, path, int(xid))
                self.check('replacement decodes from the durable replay floor',
                           'streaming=1 replay_lsn=' + held['replay'] in path.read_text(), True)
                writer.query("INSERT INTO native_source VALUES (4512,'after restart'); COMMIT")
        self.wait_feedback(subscription)
        final = self.progress(scope, 'after replacement commit')
        self.check('replay skips the published commit and reconstructs the earlier transaction',
                   (final['commits'] - baseline['commits'], final['publications'] - baseline['publications'],
                    final['chunks'] > 1, final['replay'], final['feedback']),
                   (2, 2, True, final['published'], final['published']))
        self.native_equal()
        self.check('replacement publishes the original prefix and post-restart suffix exactly once',
                   self.value('SELECT count(*) FROM native_mirror.native_source WHERE id>=4000'), '514')


if __name__ == '__main__':
    sys.exit(ManagedStreaming().run())
