#!/usr/bin/env python3
"""Private fixed 32-commit replay on the signed managed ordered path."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
import re
import sys
import time

from managed_grouped_benchmark import ManagedBaseline, ROOT
from session import Session
from wal_direct_profile import DirectProfile

REVISION = '53a21f76b94795ffa92c2ae159c9b15ed4ce07eb'
ARCHIVE = '0855a97960c7427178dd90e5f323116710df6f1bd731e3979350d7314645ed07'
BATCH = 32
GATE = 'pg_advisory_xact_lock(19780412, 1)'


class OrderedReplay(ManagedBaseline):
    def __init__(self, arm, aged_batches, counters, image_id):
        super().__init__('ordered', BATCH * (aged_batches + 1), .125, 20)
        self.arm = arm
        self.aged_batches = aged_batches
        self.counters = counters
        self.image_id = image_id
        self.next_transaction = 0
        self.evidence.update(scope=__doc__, arm=arm, aged_batches=aged_batches,
                             stage_counters=counters, diagnostic_only=True, batches=[])

    def provenance(self):
        super().provenance()
        self.evidence['pg_lake_revision'] = self.command(
            ['git', '-C', str(ROOT), 'rev-parse', 'HEAD:vendor/pg_lake']).stdout.strip()
        self.check('signed release source', self.evidence['source_commit'], REVISION)
        self.check('ordered hour archive', self.evidence['archive_sha256'], ARCHIVE)
        self.check('pinned child image', self.evidence['images']['PUSH_PG_LAKE_IMAGE']['id'], self.image_id)
        for directory in ('managed_replay', 'stage_profile'):
            for path in (ROOT / 'experiments/wal_direct' / directory).iterdir():
                if path.is_file():
                    self.evidence['files_sha256'][str(path.relative_to(ROOT))] = hashlib.sha256(path.read_bytes()).hexdigest()

    def set_subscription(self, enabled):
        self.sql('ALTER SUBSCRIPTION managed_native ' + ('ENABLE' if enabled else 'DISABLE'))
        self.wait("SELECT active FROM pg_replication_slots WHERE slot_name='managed_native'", 't' if enabled else 'f')

    def install_profile(self):
        share = self.command(self.compose + ['exec', '-T', 'postgres', 'pg_config', '--sharedir']).stdout.strip()
        marker = json.loads(self.command(self.compose + ['exec', '-T', 'postgres', 'cat',
                    share + '/pg_lake/lake-managed-replay-profile.json']).stdout)
        self.evidence['stage_runtime'] = marker
        self.check('pinned upstream runtime', marker['upstream'], self.evidence['pg_lake_revision'])
        libraries = {Path(path).stem: digest for digest, path in
                     (entry.split() for entry in self.evidence['native_runtime_library_sha256'])}
        for name, digest in marker['libraries'].items():
            self.check(f'installed stage library {name}', libraries[name], digest)
        for name, digest in marker['instrumentation_inputs'].items():
            directory = 'managed_replay' if name == 'instrument.py' else 'stage_profile'
            self.check(f'stage input {name}', self.evidence['files_sha256'][f'experiments/wal_direct/{directory}/{name}'], digest)
        scope = f'lake_direct_{self.subscription}'
        # Keep the authenticated entry point, generation check and publication unchanged.
        # The diagnostic runs after authentication and only for the final queued batch.
        definition = self.value(f"SELECT pg_get_functiondef('{scope}.publish(pg_lsn,pg_lsn,pg_lsn,jsonb,bigint)'::regprocedure)")
        anchor = f'RETURN {scope}.publish_internal('
        if definition.count(anchor) != 1 or definition.index('assert_native_worker') > definition.index(anchor):
            raise RuntimeError('unexpected signed publish wrapper')
        mode = 3 if self.counters else 4
        hooks = f'''IF (SELECT commits FROM {self.stream}) = {self.transactions - BATCH + 1} THEN
            PERFORM {GATE};
            PERFORM set_config('lake_direct.profile_boundary', $3::text, true);
            PERFORM {scope}.replay_profile({mode});
        END IF;
        '''
        self.sql(f'''CREATE FUNCTION {scope}.replay_profile(integer) RETURNS void
              AS '$libdir/pg_lake_engine', 'lake_direct_stage_profile' LANGUAGE C STRICT;
            REVOKE ALL ON FUNCTION {scope}.replay_profile(integer) FROM PUBLIC;
            {definition.replace(anchor, hooks + anchor)}''')
        self.check('worker cannot invoke the profile function directly', self.value(f'''SELECT NOT
            has_function_privilege('native_worker','{scope}.replay_profile(integer)','EXECUTE')'''), 't')

    def receipt(self):
        return json.loads(self.value(f'''SELECT json_build_object('commits', commits-1,
            'publications', publications-1,'published',published_lsn,'replay',replay_lsn,
            'confirmed',confirmed_flush_lsn) FROM {self.stream} JOIN pg_replication_slots USING (slot_name)'''))

    def queue_batch(self, source):
        for tx in range(self.next_transaction, self.next_transaction + BATCH):
            self.application_xids.append(int(source.query(self.transaction_sql(tx))[0]))
        self.next_transaction += BATCH

    def finish_batch(self, before):
        self.wait(f'SELECT commits-1 FROM {self.stream}', str(self.next_transaction), timeout=150)
        self.wait_feedback(self.subscription)
        after = self.receipt()
        self.check('source commits reached the durable receipt', after['commits'] - before['commits'], BATCH)
        self.check('exactly one ordered publication', after['publications'] - before['publications'], 1)
        self.evidence['batches'].append(after)
        return after

    def locks(self, publisher, vacuum):
        # PostgreSQL decodes the native advisory lock as classid=0,
        # objid=relation OID, objsubid=101. Keep both processes' lock types.
        return json.loads(self.value(f'''SELECT coalesce(json_agg(json_build_object(
            'pid',pid,'locktype',locktype,'table_oid',objid,'class',objsubid,
            'granted',granted,'wait_start',waitstart,'sample_time',clock_timestamp(),
            'blockers',pg_blocking_pids(pid))), '[]'::json)
            FROM pg_locks WHERE pid IN ({publisher},{vacuum})
              AND (NOT granted OR (locktype='advisory' AND objsubid=101))'''))

    def replay(self, source, before):
        record = self.evidence['measurement'] = dict(files_before=DirectProfile.files(self), lock_samples=[])
        record['resources_before'] = self.resources()
        if self.arm == 'idle':
            self.queue_batch(source)
            self.set_subscription(True)
            after = self.finish_batch(before)
        else:
            holder = Session(self.sql_args())
            maintenance = Session(self.sql_args())
            try:
                holder_pid = int(holder.query('SELECT pg_backend_pid()')[0])
                vacuum_pid = int(maintenance.query('SELECT pg_backend_pid()')[0])
                holder.query(f'BEGIN; SELECT {GATE}')
                self.queue_batch(source)
                self.set_subscription(True)
                publisher_sql = f'''SELECT pid FROM pg_locks WHERE locktype='advisory' AND NOT granted
                    AND classid=19780412 AND objid=1 AND objsubid=2
                    AND {holder_pid}=ANY(pg_blocking_pids(pid))'''
                self.wait(f'SELECT EXISTS ({publisher_sql})', 't')
                publisher = int(self.value(publisher_sql))
                record.update(publisher_pid=publisher, vacuum_pid=vacuum_pid)
                with ThreadPoolExecutor(max_workers=1) as executor:
                    vacuum_started = time.monotonic()
                    vacuum = executor.submit(maintenance.query, 'VACUUM VERBOSE iceberg_mirror.a', 150)
                    try:
                        deadline = time.monotonic() + 10
                        while time.monotonic() < deadline and not vacuum.done():
                            sample = self.locks(publisher, vacuum_pid)
                            record['lock_samples'].append(sample)
                            if any(lock['pid'] == vacuum_pid and lock['class'] == 101 and lock['granted']
                                   for lock in sample):
                                break
                        else:
                            raise RuntimeError('vacuum class-101 holder was not observed before replay')
                    finally:
                        holder.query('ROLLBACK')
                    deadline = time.monotonic() + 150
                    while not vacuum.done() and time.monotonic() < deadline:
                        record['lock_samples'].append(self.locks(publisher, vacuum_pid))
                        time.sleep(.05)
                    vacuum.result(timeout=1)
                    record['vacuum_observed_seconds'] = time.monotonic() - vacuum_started
                    record['vacuum_log'] = ''.join(maintenance.errors)
                after = self.finish_batch(before)
            finally:
                maintenance.close()
                holder.close()
            record['class_101_wait_observed'] = any(
                lock['pid'] == publisher and lock['class'] == 101 and not lock['granted']
                and vacuum_pid in lock['blockers'] for sample in record['lock_samples'] for lock in sample)
        record.update(receipt=after, files_after=DirectProfile.files(self), resources_after=self.resources())
        for service, resource in record['resources_after'].items():
            self.check(f'{service} had no OOM kill during replay', resource['memory.events']['oom_kill'],
                       record['resources_before'][service]['memory.events']['oom_kill'])
        return after

    def extract_profile(self, boundary):
        logs = self.command(self.compose + ['logs', '--no-color', 'postgres']).stdout
        marker = 'lake_native_profile '
        profiles = [json.loads(line.split(marker, 1)[1]) for line in logs.splitlines() if marker in line]
        found = [profile for profile in profiles if profile['boundary'] == boundary]
        self.check('one committed profile for the replay boundary', len(found), 1)
        profile = found[0]
        self.evidence['measurement']['profile'] = profile
        lock_log = [line for line in logs.splitlines()
                    if f"[{profile['pid']}]" in line and ('waiting for' in line or 'acquired' in line)]
        self.evidence['measurement']['publisher_wait_log'] = lock_log
        self.check('committed profile closes all stages', (profile['exit_code'], profile['unfinished_depth']), (0, 0))
        by_stage = {stage['name']: stage for stage in profile['stages']}
        self.check('catalog counters match selected profiling mode', bool(by_stage), self.counters)
        if self.counters:
            self.check('locking catalog loads were measured', by_stage.get('catalog_load', {}).get('calls', 0) > 0, True)
            self.check('native advisory acquisitions were measured', by_stage.get('native_table_lock', {}).get('calls', 0) > 0, True)
        if self.arm == 'overlap':
            self.check('profile matches sampled publisher PID', profile['pid'], self.evidence['measurement']['publisher_pid'])
            self.check('publisher class-101 wait is attributed to the compaction PID',
                       self.evidence['measurement']['class_101_wait_observed'], True)

    def exercise(self):
        self.setup()
        self.sql("ALTER SYSTEM SET pg_lake_iceberg.autovacuum='off'")
        self.sql("SELECT pg_reload_conf()")
        self.wait('SHOW pg_lake_iceberg.autovacuum', 'off')
        self.sql("ALTER DATABASE capture SET log_lock_waits='on'; ALTER DATABASE capture SET deadlock_timeout='100ms'")
        self.sql("ALTER DATABASE capture SET lake_replication.group_independent_inserts=on")
        self.start_subscription()
        self.wait_initial_copy()
        self.set_subscription(False)
        self.install_profile()
        source = Session(self.application_sql_args())
        try:
            # Seed the first real mixed batch. The replay always updates/deletes prior keys.
            for _ in range(self.aged_batches):
                self.queue_batch(source)
            self.set_subscription(True)
            self.wait(f'SELECT commits-1 FROM {self.stream}', str(self.next_transaction),
                      timeout=max(150, 15 * self.aged_batches))
            self.wait_feedback(self.subscription)
            self.set_subscription(False)
            self.check('age uses one publication per 32 commits', self.receipt()['publications'], self.aged_batches)
            after = self.replay(source, self.receipt())
            self.verify_source()
            self.equal()
            self.extract_profile(after['published'])
        finally:
            source.close()
            self.collect_runtime()
        measured = self.publications[1:]
        self.check('all original source transactions are in fixed batches',
                   [int(p[1]) for p in measured], [BATCH] * (self.aged_batches + 1))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--arm', required=True, choices=('idle', 'overlap'))
    parser.add_argument('--aged-batches', type=int, required=True)
    parser.add_argument('--image-id', required=True, help='sha256 ID of the single pinned diagnostic child image')
    parser.add_argument('--counters-off', action='store_true', help='same child image, backend totals only')
    args = parser.parse_args()
    if not 1 <= args.aged_batches <= 900:
        parser.error('--aged-batches must be 1–900')
    if not re.fullmatch(r'sha256:[0-9a-f]{64}', args.image_id):
        parser.error('--image-id must be an exact sha256 image ID')
    return OrderedReplay(args.arm, args.aged_batches, not args.counters_off, args.image_id).run()


if __name__ == '__main__':
    sys.exit(main())
