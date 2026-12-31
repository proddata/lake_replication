#!/usr/bin/env python3
"""Rehearse development SQL upgrade and stopped logical restore of a populated Iceberg mirror."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import sys
import tarfile
import tempfile

from managed_native import ManagedNative
from probe import ROOT


UPGRADE = "ALTER EXTENSION lake_replication UPDATE TO '0.1.0-beta.5'"
VERSION = "SELECT extversion FROM pg_extension WHERE extname='lake_replication'"
SLOT = "SELECT NOT active AND invalidation_reason IS NULL FROM pg_replication_slots WHERE slot_name='upgrade_sub'"
MIRROR = 'upgrade_mirror.upgrade_items'
RESTORE_DB = 'upgrade_restore'
DUMP = '/tmp/iceberg-upgrade.dump'
EQUAL = """
    SELECT NOT EXISTS (
        (TABLE public.upgrade_items EXCEPT ALL TABLE upgrade_mirror.upgrade_items)
        UNION ALL
        (TABLE upgrade_mirror.upgrade_items EXCEPT ALL TABLE public.upgrade_items)
    )
"""


class IcebergLogicalRestore(ManagedNative):
    database = 'capture'

    def sql_args(self):
        args = super().sql_args()
        args[-1] = self.database
        return args

    def stopped_state(self):
        return json.loads(self.value("""
            SELECT jsonb_build_object(
                'target_oid', 'upgrade_mirror.upgrade_items'::regclass::oid,
                'metadata', (SELECT metadata_location FROM pg_catalog.iceberg_tables
                    WHERE table_namespace='upgrade_mirror' AND table_name='upgrade_items'),
                'rows', (SELECT jsonb_agg(to_jsonb(i) ORDER BY id) FROM upgrade_mirror.upgrade_items i),
                'checkpoint', (SELECT to_jsonb(c) FROM lake_replication.checkpoints c),
                'copy', (SELECT to_jsonb(c) FROM lake_replication.initial_copies c),
                'slot', (SELECT to_jsonb(s) FROM (
                    SELECT slot_name, plugin, datoid, active, temporary, restart_lsn,
                           confirmed_flush_lsn, invalidation_reason
                    FROM pg_replication_slots WHERE slot_name='upgrade_sub'
                ) s))
        """))

    def dump_stopped_database(self):
        # The local writable Iceberg definition must never run against the retained objects.
        self.command(self.compose + ['exec', '-T', '-u', 'postgres', 'postgres',
                                    'pg_dump', '--format=custom', '--exclude-table=' + MIRROR,
                                    '--dbname=' + self.database, '--file=' + DUMP])

    def object_inventory(self):
        result = self.command(self.compose + ['run', '--rm', '--no-deps', '-T', 'storage-init',
            'mc alias set push http://storage:9000 lake-push push-fixture-only >/dev/null; '
            'mc ls --recursive --json push/lake-push/iceberg/'])
        objects = [json.loads(line) for line in result.stdout.splitlines()]
        return sorted((obj['key'], obj['etag'], obj['size']) for obj in objects)

    def restore_sections(self, *sections):
        for section in sections:
            command = self.compose + ['exec', '-T', '-u', 'postgres', 'postgres',
                                      'pg_restore', '--single-transaction', '--section=' + section,
                                      '--dbname=' + self.database]
            if section == 'data':
                # The extension already installed its paired checkpoint constraints.
                command.append('--disable-triggers')
            self.command(command + [DUMP])

    def rehearse_logical_restore(self, before, after):
        inventory = self.object_inventory()
        base = 's3://lake-push/iceberg/'
        keys = {key for key, _, _ in inventory}
        self.check('both stopped and current metadata files exist in MinIO',
                   all(path.startswith(base) and path.removeprefix(base) in keys
                       for path in (before['metadata'], after['metadata'])), True)
        self.evidence['logical_restore'] = dict(
            database=RESTORE_DB, attached_metadata=before['metadata'], live_metadata=after['metadata'],
            object_count=len(inventory),
            inventory_sha256=hashlib.sha256(json.dumps(inventory).encode()).hexdigest(),
        )
        self.sql(f'CREATE DATABASE {RESTORE_DB} TEMPLATE template0')
        original, self.database = self.database, RESTORE_DB
        try:
            self.restore_sections('pre-data')
            # Recreate only the name required by the dump's regclass mappings, using
            # pg_lake's external read-only attachment to the recorded snapshot.
            self.command(self.sql_args() + ['-v', 'metadata=' + before['metadata']], input=f"""
                CREATE FOREIGN TABLE {MIRROR} () SERVER pg_lake OPTIONS (path :'metadata');
                GRANT SELECT ON {MIRROR} TO upgrade_reader;
            """)
            self.check('restored Iceberg attachment exposes no write operations',
                       self.value(f"SELECT pg_relation_is_updatable('{MIRROR}'::regclass, true)"),
                       '0')
            self.restore_sections('data', 'post-data')
            self.check('logical restore installs beta.5 SQL', self.value(VERSION), '0.1.0-beta.5')
            missing = self.sql('SELECT lake_replication.validate_runtime_state()', required=False)
            self.check('runtime validation rejects missing local claims',
                       missing.returncode != 0 and '23514:' in missing.stderr
                       and 'journal target ownership is incomplete' in missing.stderr, True)
            self.check('claim recovery inserts one row and is idempotent',
                       self.value('SELECT lake_replication.rebuild_restored_journal_claims(); '
                                  'SELECT lake_replication.rebuild_restored_journal_claims()'), '1\n0')
            self.sql('SELECT lake_replication.validate_runtime_state()')
            restored = self.stopped_state()
            self.check('restored claim binds the new local attachment OID to the original source relation',
                       self.value(f"""
                           SELECT count(*)=1 AND bool_and(o.target_oid='{MIRROR}'::regclass
                                                          AND o.remote_relation_id={self.source_oid})
                           FROM lake_replication.journal_target_ownership o
                           JOIN lake_replication.relations r USING(subscription_id,remote_relation_id)
                           WHERE r.destination_relation=o.target_oid
                       """), 't')
            self.check('restored attachment OID differs from original',
                       restored['target_oid'] != before['target_oid'], True)
            self.check('logical restore retains journal positions and completed copy',
                       [restored['checkpoint'], restored['copy']], [before['checkpoint'], before['copy']])
            self.check('reader sees exact retained Iceberg rows and checkpoint through restored grants',
                       json.loads(self.value(f"""
                           SET ROLE upgrade_reader;
                           SELECT jsonb_build_array(
                               (SELECT jsonb_agg(to_jsonb(i) ORDER BY id) FROM {MIRROR} i),
                               (SELECT published_lsn FROM lake_replication.checkpoints))
                       """)), [before['rows'], before['checkpoint']['published_lsn']])
            fence = """
                SELECT desired_state='stopped' AND l.publication_mode='journaled'
                       AND NOT lake_replication.worker_binding_matches(l.subscription_id)
                       AND s.state='error'
                       AND s.last_error LIKE '%inherited destination binding requires an explicit rebuild'
                       AND NOT EXISTS (SELECT FROM pg_stat_activity WHERE datname=current_database()
                                       AND backend_type='lake_replication supervisor')
                FROM lake_replication.worker_launch_config l
                JOIN lake_replication.subscriptions s USING(subscription_id)
            """
            self.check('launcher fences the restored registration', self.wait(fence, 't'), 't')
            self.sql("LOAD 'lake_replication'; ALTER SUBSCRIPTION upgrade_sub ENABLE")
            self.check('launcher returns an enable attempt on the clone to stopped', self.wait(fence, 't'), 't')
            refused = self.sql("LOAD 'lake_replication'; DROP SUBSCRIPTION upgrade_sub", required=False)
            self.check('clone DROP cannot authorize original slot cleanup',
                       refused.returncode != 0 and
                       'inherited destination binding cannot authorize source slot cleanup' in refused.stderr,
                       True)
        finally:
            self.database = original
        self.check('logical clone leaves the original slot, checkpoint, copy and mirror unchanged',
                   self.stopped_state(), after)
        self.check('logical clone leaves MinIO object keys, ETags and sizes unchanged',
                   self.object_inventory(), inventory)


class IcebergUpgrade(IcebergLogicalRestore):
    def __init__(self, packaged=False):
        self.packaged = packaged
        super().__init__()
        self.evidence.update(scope=__doc__, unqualified=[
            'beta.4 executable compatibility or binary replacement from beta.4',
            'hosted or provider-managed environments',
            'release package upgrade support',
            'replication resumption or writable Iceberg recovery from a logical restore',
            'object recovery after expiration or deletion',
        ])

    def install_upgrade_sql(self):
        expected = self.archive.with_name(self.archive.name + '.sha256').read_text().split()[0]
        self.check('archive matches adjacent SHA-256', self.evidence['archive_sha256'], expected)
        with tarfile.open(self.archive, 'r:gz') as bundle:
            revision, = [entry for entry in bundle.getmembers() if entry.name.endswith('/SOURCE_REVISION')]
            grants, = [entry for entry in bundle.getmembers() if entry.name.endswith('/WORKER_GRANTS.sql')]
            self.evidence['archive_source_revision'] = bundle.extractfile(revision).read().decode().strip()
            self.worker_grants = bundle.extractfile(grants).read().decode()
            update = 'lake_replication--0.1.0-beta.4--0.1.0-beta.5.sql'
            if self.packaged:
                script, = [e for e in bundle if e.name.endswith('/DEVELOPMENT_UPDATES/' + update)]
                digest = hashlib.sha256(bundle.extractfile(script).read()).hexdigest()
        self.install(development_upgrade=self.packaged)
        self.sql('DROP EXTENSION lake_replication')
        filenames = ['lake_replication--0.1.0-beta.4.sql']
        if self.packaged:
            installed = self.command(self.compose + [
                'exec', '-T', 'postgres', 'sh', '-ec',
                'sha256sum "$(pg_config --sharedir)/extension/$1"', 'installed-update', update])
            self.check('installed SQL matches packaged update', installed.stdout.split()[0], digest)
            self.evidence['packaged_update_sha256'] = digest
        else:
            filenames.append(update)
        with tempfile.TemporaryDirectory() as scratch:
            source = Path(scratch)
            extension = source / 'extensions/lake_replication'
            extension.mkdir(parents=True)
            for name in ('Makefile', 'build-extension-sql.sh', 'extension-config-dump.sql',
                         'extension-config-dump-beta5.sql'):
                shutil.copy2(ROOT / 'extensions/lake_replication' / name, extension / name)
            shutil.copytree(ROOT / 'migrations', source / 'migrations')
            self.command(['make', '-s', '-C', str(extension), 'generate'])
            self.evidence['development_sql_sha256'] = {}
            for name in filenames:
                content = (extension / name).read_text()
                digest = hashlib.sha256(content.encode()).hexdigest()
                result = self.command(self.compose + [
                    'exec', '-T', '-u', 'root', 'postgres', 'sh', '-ec',
                    'sql="$(pg_config --sharedir)/extension/$1"; cat > "$sql"; sha256sum "$sql"',
                    'install-development-sql', name], input=content)
                self.check('server SQL matches generated SQL ' + name, result.stdout.split()[0], digest)
                self.evidence['development_sql_sha256'][name] = digest

    def exercise(self):
        self.step('install archive and development SQL', self.install_upgrade_sql)
        self.sql((ROOT / 'tests/local_iceberg/managed_iceberg_upgrade_seed.sql').read_text())
        self.check('source-generated beta.4 extension is active', self.value(VERSION), '0.1.0-beta.4')
        self.check('beta.4 copy populates the Iceberg target', self.value(EQUAL), 't')
        self.check('beta.4 source slot is stopped and valid', self.value(SLOT), 't')
        self.sql("BEGIN; UPDATE public.upgrade_items SET note='replayed update' WHERE id=1; "
                 "DELETE FROM public.upgrade_items WHERE id=2; "
                 "INSERT INTO public.upgrade_items VALUES (3,'replayed insert'); COMMIT")
        before = self.evidence['before_upgrade'] = self.stopped_state()
        self.check('old mirror is backed by an Iceberg metadata object in MinIO',
                   bool(before['metadata'] and before['metadata'].startswith('s3://lake-push/')), True)
        self.check('old mirror excludes changes from retained WAL', before['rows'],
                   [{'id': 1, 'note': 'before upgrade'}, {'id': 2, 'note': 'delete during stop'}])

        refused = self.sql("BEGIN; UPDATE lake_replication.worker_launch_config "
                           f"SET desired_state='running'; {UPGRADE}", required=False)
        self.check('upgrade refuses an enabled registration',
                   refused.returncode != 0 and '55000:' in refused.stderr
                   and 'stop subscriptions and restart with the new binaries' in refused.stderr, True)
        self.check('refused upgrade keeps the original state', self.stopped_state(), before)

        self.sql(f'BEGIN; {UPGRADE}; ROLLBACK')
        self.check('rollback restores beta.4 SQL version', self.value(VERSION), '0.1.0-beta.4')
        self.check('rollback preserves target, data, checkpoint, copy and slot', self.stopped_state(), before)

        self.sql(UPGRADE)
        self.check('committed upgrade installs beta.5 SQL', self.value(VERSION), '0.1.0-beta.5')
        self.sql('SELECT lake_replication.validate_runtime_state()')
        self.check('committed upgrade preserves target, data, checkpoint, copy and slot',
                   self.stopped_state(), before)
        self.check('upgrade retains journaled mode, stopped state and original relation ownership',
                   self.value("""
                       SELECT l.publication_mode='journaled' AND l.desired_state='stopped'
                           AND l.journal_worker_oid IS NULL
                           AND o.target_oid='upgrade_mirror.upgrade_items'::regclass
                           AND o.remote_relation_id='public.upgrade_items'::regclass
                       FROM lake_replication.worker_launch_config l
                       JOIN lake_replication.journal_target_ownership o USING(subscription_id)
                   """), 't')
        self.check('existing reader still sees the baseline rows and published checkpoint',
                   self.value("""
                       SET ROLE upgrade_reader;
                       SELECT (SELECT string_agg(note, ',' ORDER BY id)
                               FROM upgrade_mirror.upgrade_items) || ':' ||
                              (SELECT published_lsn::text FROM lake_replication.checkpoints);
                   """), 'before upgrade,delete during stop:' + before['checkpoint']['published_lsn'])
        self.source_oid = int(self.value("SELECT 'public.upgrade_items'::regclass::oid"))
        self.step('capture stopped logical backup with separate Iceberg metadata pointer',
                  self.dump_stopped_database)

        self.command(self.sql_args() + ['-v', 'worker_login=upgrade_worker',
                                        '-v', 'destination_schema=upgrade_mirror', '-f', '-'],
                     input=self.worker_grants)
        self.sql('ALTER FOREIGN TABLE upgrade_mirror.upgrade_items OWNER TO upgrade_worker')
        self.command(self.compose + ['exec', '-T', '-u', 'postgres', 'postgres', 'sh', '-ec',
                                    'umask 077; cat > /tmp/iceberg-upgrade.env'],
                     input='LAKE_SOURCE_USER=upgrade_source\nLAKE_DESTINATION_USER=upgrade_worker\n'
                           'LAKE_SOURCE_TLS_MODE=disable\nLAKE_DESTINATION_TLS_MODE=disable\n')
        self.sql('LOAD \'lake_replication\'; '
                 'ALTER SUBSCRIPTION upgrade_sub SET (lake_journal_worker=upgrade_worker); '
                 'ALTER SUBSCRIPTION upgrade_sub ENABLE')
        self.check('journal worker replays retained insert, update and delete', self.wait(EQUAL, 't'), 't')
        self.sql("INSERT INTO public.upgrade_items VALUES (4,'after enable')")
        self.check('journal worker continues publishing new changes', self.wait(EQUAL, 't'), 't')
        self.wait("""
            SELECT EXISTS (SELECT FROM pg_stat_activity
                           WHERE datname=current_database()
                             AND backend_type='lake_replication supervisor')
        """, 't')
        self.sql("LOAD 'lake_replication'; ALTER SUBSCRIPTION upgrade_sub DISABLE")
        self.wait("SELECT health_state FROM lake_replication.subscription_status "
                  "WHERE subscription_name='upgrade_sub'", 'stopped')
        self.wait(SLOT, 't')
        self.wait("""
            SELECT NOT EXISTS (SELECT FROM pg_stat_activity
                               WHERE datname=current_database()
                                 AND backend_type='lake_replication supervisor')
        """, 't')
        after = self.evidence['after_drain'] = self.stopped_state()
        self.check('live worker drains and advances the original slot and checkpoint',
                   self.value("""
                       SELECT c.published_lsn > i.consistent_lsn
                           AND c.published_lsn = c.staged_lsn
                           AND c.acknowledged_lsn = s.confirmed_flush_lsn
                           AND c.published_lsn <= s.confirmed_flush_lsn
                       FROM lake_replication.checkpoints c
                       JOIN lake_replication.initial_copies i USING(subscription_id)
                       JOIN lake_replication.worker_launch_config l USING(subscription_id)
                       JOIN pg_replication_slots s USING(slot_name)
                   """), 't')
        self.check('replay keeps original mirror identity and completed initial copy',
                   [after['target_oid'], after['copy']], [before['target_oid'], before['copy']])
        self.check('replay commits a new Iceberg metadata location',
                   after['metadata'] != before['metadata'], True)
        self.step('restore logical state and inspect retained Iceberg snapshot in a fenced clone',
                  lambda: self.rehearse_logical_restore(before, after))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--packaged', action='store_true', help='require the development update archive')
    sys.exit(IcebergUpgrade(parser.parse_args().packaged).run())
