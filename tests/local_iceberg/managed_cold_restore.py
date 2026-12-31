#!/usr/bin/env python3
"""Rehearse a coordinated, offline PostgreSQL and MinIO restore in a new Compose project."""
import json
import sys
import tarfile

from managed_native import ManagedNative


# The restore cluster must have the matching payload before its first startup.
# Re-provision only the disposable fixture's loopback login settings.
RESTORE = r'''
set -eu
echo "$1  /tmp/archive.tar.gz" | sha256sum -c -
shift
bundle=$(mktemp -d)
tar -xzf /tmp/archive.tar.gz -C "$bundle" --strip-components=1
"$bundle/install.sh" --verify-profile ordered-projection
umask 077
for pair in local-iceberg:local_worker managed-native:native_worker; do
    path=/tmp/${pair%:*}.env
    printf '%s\n' LAKE_SOURCE_USER=local_source LAKE_DESTINATION_USER="${pair#*:}" \
        LAKE_SOURCE_TLS_MODE=disable LAKE_DESTINATION_TLS_MODE=disable > "$path"
    chown postgres:postgres "$path"
done
exec docker-entrypoint.sh "$@"
'''

# Run with the source mounted read-only, outside both database networks.
COPY = r'''
set -eu
test -z "$(ls -A /restored)"
test -n "$(ls -A /original)"
if [ "$1" = source-data ]; then
    test ! -e /original/postmaster.pid
    LC_ALL=C "$(pg_config --bindir)/pg_controldata" /original | grep -Eq '^Database cluster state: +shut down$'
else
    test -d /original/lake-push
fi
cp -a /original/. /restored/
manifest() {
    (cd "$1"; find . -type f -print0 | LC_ALL=C sort -z | xargs -0 sha256sum)
}
manifest /original > /tmp/original
manifest /restored > /tmp/restored
cmp /tmp/original /tmp/restored
wc -l < /tmp/restored
sha256sum /tmp/restored
'''


class ColdRestore(ManagedNative):
    check_monitor = True

    def exercise(self):
        self.evidence.update(scope=__doc__, restore_project=self.project + '-restore')
        self.evidence['unqualified'].extend(['online backup', 'object version rollback', 'cross-host recovery'])
        with tarfile.open(self.archive) as archive:
            program, = [m for m in archive.getmembers() if m.name.endswith('/check-cold-restore.py') and m.isfile()]
            self.checker = archive.extractfile(program).read().decode()
        original = self.compose
        self.restored = None
        try:
            super().exercise()
        finally:
            restored, self.compose = self.restored, original
            if restored is not None:
                try:
                    logs = self.command(restored + ['logs', '--no-color'], required=False)
                    (self.output / 'restore.log').write_text(logs.stdout + logs.stderr)
                finally:
                    cleanup = self.command(restored + ['down', '-v', '--remove-orphans'], required=False, timeout=90)
                    self.check('restored project cleanup', cleanup.returncode, 0)

    def login_files(self):
        result = self.command(self.compose + ['exec', '-T', '-u', 'postgres', 'postgres', 'sh', '-ec', """
            for path in /tmp/local-iceberg.env /tmp/managed-native.env; do
                test "$(stat -c '%U:%a' "$path")" = postgres:600
                sha256sum "$path"
            done"""])
        return result.stdout.splitlines()

    def checkpoint(self, subscription):
        return json.loads(self.value(f"""
            SELECT json_build_object(
                'system', (SELECT system_identifier::text FROM pg_control_system()),
                'database', (SELECT oid FROM pg_database WHERE datname=current_database()),
                'timeline', (SELECT timeline_id FROM pg_control_checkpoint()),
                'extension', (SELECT extversion FROM pg_extension WHERE extname='lake_replication'),
                'registration', (SELECT row_to_json(r) FROM lake_replication.native_registration r
                    WHERE subscription_id={subscription} AND NOT running),
                'target', (SELECT target_oid FROM lake_replication.native_target_identity
                    WHERE subscription_id={subscription}),
                'disabled', (SELECT count(*) FROM lake_replication.worker_launch_config
                    WHERE desired_state='stopped'),
                'copies', (SELECT json_object_agg(remote_relation_id, consistent_lsn)
                    FROM lake_replication.initial_copies WHERE state='ready'),
                'transactions', (SELECT json_object_agg(transaction_id, json_build_array(end_lsn,state,batch_id))
                    FROM lake_replication.transactions),
                'batches', (SELECT json_object_agg(batch_id,json_build_array(last_end_lsn,state))
                    FROM lake_replication.batches),
                'native', (SELECT row_to_json(s) FROM lake_direct_{subscription}.stream s),
                'journal', (SELECT row_to_json(c) FROM lake_replication.checkpoints c
                    JOIN lake_replication.subscriptions USING(subscription_id)
                    WHERE subscription_name='local_iceberg'),
                'metadata', (SELECT json_object_agg(table_namespace||'.'||table_name,metadata_location)
                    FROM pg_catalog.iceberg_tables WHERE table_namespace IN ('native_mirror','iceberg_mirror')),
                'slots', (SELECT json_object_agg(slot_name,confirmed_flush_lsn) FROM pg_replication_slots
                    WHERE NOT temporary AND NOT active AND plugin='pgoutput' AND invalidation_reason IS NULL
                      AND wal_status IN ('reserved','extended') AND restart_lsn<=confirmed_flush_lsn),
                'mirrors', json_build_array(
                    (SELECT json_agg(n ORDER BY id) FROM native_mirror.native_source n),
                    (SELECT json_agg(a ORDER BY id) FROM iceberg_mirror.a a),
                    (SELECT json_agg(b ORDER BY id) FROM iceberg_mirror.b b)))"""))

    def prepare_restore(self):
        target = self.evidence['restore_project']
        override = self.output / 'restore.json'
        override.write_text(json.dumps({'volumes': {'older-objects': {}}, 'services': {
            'permissions': {'volumes': ['older-objects:/older-objects']},
            'postgres': {
            'entrypoint': ['sh', '-ec', RESTORE.replace('$', '$$'), 'restore', self.evidence['archive_sha256']]
        }}}))
        self.restored = self.compose.copy()
        self.restored[self.compose.index(self.project)] = target
        self.restored += ['-f', str(override)]
        self.command(self.restored + ['create', '--pull', 'never'], timeout=90)

    def copy_volume(self, volume, destination):
        image = self.evidence['images']['PUSH_PG_LAKE_IMAGE']['id']
        target = self.evidence['restore_project']
        src, dst = self.project + '_' + volume, target + '_' + destination
        for name, project in ((src, self.project), (dst, target)):
            labels = json.loads(self.command(['docker', 'volume', 'inspect', name,
                                              '--format', '{{json .Labels}}']).stdout)
            self.check('owned volume ' + name, labels['com.docker.compose.project'], project)
        out = self.command(['docker', 'run', '--rm', '--network', 'none', '--user', 'root',
                            '--mount', f'type=volume,src={src},dst=/original,readonly',
                            '--mount', f'type=volume,src={dst},dst=/restored',
                            '--entrypoint', 'sh', image, '-ec', COPY, 'copy', volume], timeout=120)
        count, digest = out.stdout.strip().splitlines()
        self.evidence.setdefault('volume_manifests', {})[destination] = dict(files=int(count), sha256=digest.split()[0])
        self.check('nonempty verified copy of ' + destination, int(count) > 0, True)

    def check_pair(self, project, objects, manifest=None):
        command = ['docker', 'run', '-i', '--rm', '--network', 'none', '--user', 'root',
                   '--mount', f'type=volume,src={project}_source-data,dst=/database,readonly',
                   '--mount', f'type=volume,src={project}_{objects},dst=/objects,readonly',
                   '--entrypoint', 'python3', self.evidence['images']['PUSH_PG_LAKE_IMAGE']['id'],
                   '-c', self.checker, 'capture' if manifest is None else 'verify',
                   '--database', '/database', '--objects', '/objects',
                   '--archive-sha256', self.evidence['archive_sha256']]
        result = self.command(command, input=manifest, required=False, timeout=120)
        if result.returncode not in (0, 2):
            raise RuntimeError('offline restore comparison unavailable: ' + result.stderr[-300:])
        return result.returncode, json.loads(result.stdout)

    def stop_copies(self):
        self.stop_native()
        self.sql('ALTER SUBSCRIPTION local_iceberg DISABLE')
        self.wait("SELECT health_state FROM lake_replication.subscription_status "
                  "WHERE subscription_name='local_iceberg'", 'stopped')
        self.wait('SELECT count(*) FROM pg_replication_slots WHERE NOT active AND NOT temporary', '2')
        self.native_equal()
        self.equal()

    def keep_older_store(self, subscription):
        # Freeze an earlier store before either mirror contains the sentinel.
        self.prepare_restore()
        self.stop_copies()
        self.command(self.compose + ['stop', 'storage'])
        self.copy_volume('object-data', 'older-objects')
        self.command(self.compose + ['start', 'storage'])
        self.sql('ALTER SUBSCRIPTION local_iceberg ENABLE; ALTER SUBSCRIPTION managed_native ENABLE')
        self.wait("SELECT slot_active FROM lake_replication.native_subscription_status "
                  "WHERE subscription_name='managed_native'", 't')
        self.sql("""BEGIN;
            INSERT INTO native_source VALUES (650,'published before backup');
            INSERT INTO a VALUES (650,'published before backup');
            COMMIT""")
        self.native_equal()
        self.wait("SELECT count(*) FROM iceberg_mirror.a WHERE id=650", '1')
        self.wait_feedback(subscription)

    def restore(self):
        self.command(self.compose + ['stop', 'postgres', 'pgduck'], timeout=90)
        self.command(self.compose + ['stop', 'storage'])
        self.check('backup project has no running services',
                   self.command(self.compose + ['ps', '--status', 'running', '--services']).stdout.strip(), '')
        code, pair = self.check_pair(self.project, 'object-data')
        self.check('capture paired offline manifest', code, 0)
        self.evidence['restore_manifest'] = pair
        manifest = json.dumps(pair, sort_keys=True)
        (self.output / 'cold-manifest.json').write_text(manifest)
        self.compose = self.restored
        for volume in ('source-data', 'object-data'):
            self.copy_volume(volume, volume)
        target = self.evidence['restore_project']
        self.check('refuse older object store with newer database before opening it',
                   self.check_pair(target, 'older-objects', manifest),
                   (2, {'status': 'mismatch', 'components': ['objects']}))
        self.check('restore services remain offline after refusal',
                   self.command(self.compose + ['ps', '--status', 'running', '--services']).stdout.strip(), '')
        self.check('accept matching database and store before startup',
                   self.check_pair(target, 'object-data', manifest), (0, {'status': 'matched'}))
        container = self.command(self.compose + ['ps', '-aq', 'postgres']).stdout.strip()
        self.command(['docker', 'cp', str(self.archive), container + ':/tmp/archive.tar.gz'])
        # The restored store already contains the bucket, policies and users.
        self.command(self.compose + ['run', '--rm', '--no-deps', 'permissions'])
        for service in ('storage', 'pgduck', 'postgres'):
            self.command(self.compose + ['up', '-d', '--no-deps', '--no-recreate', '--pull', 'never',
                                         '--wait', '--wait-timeout', '60', service], timeout=80)
        self.wait('SELECT 1', '1')

    def drop_and_verify(self, subscription):
        self.keep_older_store(subscription)
        self.stop_copies()
        self.sql("""BEGIN;
            INSERT INTO native_source VALUES (700,'pending');
            INSERT INTO a VALUES (700,'pending');
            UPDATE b SET note='pending' WHERE id=2;
            COMMIT;
            CHECKPOINT;""")
        before = self.checkpoint(subscription)
        self.check('both launches stopped and both journal copies ready',
                   [before['disabled'], len(before['copies'])], [2, 2])
        self.check('native registration retains its target',
                   [before['registration']['target_schema'], str(before['target'])],
                   ['native_mirror', self.value("SELECT 'native_mirror.native_source'::regclass::oid")])
        self.check('both slots have usable retained history', len(before['slots']), 2)
        self.check('all three Iceberg metadata pointers exist',
                   sum(bool(v) for v in before['metadata'].values()), 3)
        credentials = self.login_files()
        self.restore()
        self.check('worker login files match in content, owner and permissions', self.login_files(), credentials)
        self.sql('SELECT lake_replication.validate_runtime_state()')
        self.check('cold restore preserves identity, slots, receipts, metadata and mirror rows',
                   self.checkpoint(subscription), before)
        self.check('pending source commit is present only on the source', self.value("""
            SELECT EXISTS (SELECT FROM native_source WHERE id=700)
               AND EXISTS (SELECT FROM a WHERE id=700)
               AND NOT EXISTS (SELECT FROM native_mirror.native_source WHERE id=700)
               AND NOT EXISTS (SELECT FROM iceberg_mirror.a WHERE id=700)"""), 't')
        self.sql('ALTER SUBSCRIPTION local_iceberg ENABLE; ALTER SUBSCRIPTION managed_native ENABLE')
        self.native_equal()
        self.wait('SELECT count(*) FROM iceberg_mirror.a WHERE id=700', '1')
        self.equal()
        self.wait_feedback(subscription)
        self.check('native replay accounts for the pending commit once',
                   int(self.value(f'SELECT commits FROM lake_direct_{subscription}.stream')),
                   before['native']['commits'] + 1)
        self.sql("""BEGIN;
            UPDATE native_source SET note='after restore' WHERE id=700;
            DELETE FROM a WHERE id=700;
            COMMIT""")
        self.native_equal()
        self.wait('SELECT count(*) FROM iceberg_mirror.a WHERE id=700', '0')
        self.equal()
        self.wait_feedback(subscription)
        self.check('continued native publication accounts for one further transaction',
                   int(self.value(f'SELECT commits FROM lake_direct_{subscription}.stream')),
                   before['native']['commits'] + 2)
        self.verify_monitor('ok', 0)
        super().drop_and_verify(subscription)


if __name__ == '__main__':
    sys.exit(ColdRestore().run())
