#!/usr/bin/env python3
"""Rehearse a writable Iceberg rebuild and reader routing after a fenced logical restore."""
from contextlib import ExitStack, closing
import json
import sys
import tarfile

from managed_iceberg_upgrade import EQUAL, MIRROR, RESTORE_DB, SLOT, IcebergLogicalRestore
from session import Session


REBUILD_DB = 'upgrade_rebuild'
REBUILT_MIRROR = 'rebuilt_mirror.upgrade_items'
HEAP_DUMP = '/tmp/iceberg-rebuild-heap.dump'
REBUILT_EQUAL = EQUAL.replace('upgrade_mirror', 'rebuilt_mirror')
READER = 'rebuild_reader'
ITEM_ROWS = 'SELECT jsonb_agg(to_jsonb(i) ORDER BY id) FROM {} i'


class IcebergRebuild(IcebergLogicalRestore):
    def __init__(self):
        super().__init__()
        self.evidence.update(scope=__doc__, reader_routes={}, unqualified=[
            'external application routing, connection pool recycling and interruption bounds',
            'reader rollback after application writes diverge',
            'hosted or provider-managed environments',
            'recovery of missing objects or continued use of inherited replication state',
        ])

    def read_package(self):
        expected = self.archive.with_name(self.archive.name + '.sha256').read_text().split()[0]
        self.check('archive matches adjacent SHA-256', self.evidence['archive_sha256'], expected)
        with tarfile.open(self.archive, 'r:gz') as bundle:
            revision, = [e for e in bundle.getmembers() if e.name.endswith('/SOURCE_REVISION')]
            grants, = [e for e in bundle.getmembers() if e.name.endswith('/WORKER_GRANTS.sql')]
            self.evidence['archive_source_revision'] = bundle.extractfile(revision).read().decode().strip()
            self.worker_grants = bundle.extractfile(grants).read().decode()

    def start_mirror(self, subscription, schema, worker, publication):
        self.command(self.sql_args() + ['-v', 'worker_login=' + worker,
                                        '-v', 'destination_schema=' + schema, '-f', '-'],
                     input=self.worker_grants)
        credential_file = '/tmp/' + worker + '.env'
        self.command(self.compose + ['exec', '-T', '-u', 'postgres', 'postgres', 'sh', '-ec',
                                    'umask 077; cat > "$1"', 'worker-credentials', credential_file],
                     input=f'LAKE_SOURCE_USER=upgrade_source\nLAKE_DESTINATION_USER={worker}\n'
                           'LAKE_SOURCE_TLS_MODE=disable\nLAKE_DESTINATION_TLS_MODE=disable\n')
        self.sql(f"""
            CREATE SUBSCRIPTION {subscription} CONNECTION
                'host=127.0.0.1 port=5432 dbname={self.database} user=upgrade_source sslmode=disable'
                PUBLICATION {publication} WITH (
                    lake_target='iceberg', lake_publication_mode='journaled',
                    lake_target_schema='{schema}', lake_journal_worker='{worker}',
                    lake_credential_file='{credential_file}');
        """)

    def wait_stopped(self):
        self.wait("SELECT health_state FROM lake_replication.subscription_status "
                  "WHERE subscription_name='upgrade_sub'", 'stopped')
        self.wait(SLOT, 't')
        self.wait("""
            SELECT NOT EXISTS (SELECT FROM pg_stat_activity
                               WHERE datname=current_database()
                                 AND backend_type='lake_replication supervisor')
        """, 't')

    def seed_and_backup(self):
        self.sql("""
            CREATE ROLE upgrade_source LOGIN REPLICATION;
            CREATE ROLE upgrade_worker LOGIN;
            CREATE ROLE upgrade_reader LOGIN;
            CREATE SCHEMA upgrade_mirror;
            CREATE TABLE public.upgrade_items(id bigint PRIMARY KEY, note text NOT NULL);
            INSERT INTO public.upgrade_items VALUES (1, 'published'), (2, 'deleted after backup');
            CREATE PUBLICATION upgrade_pub FOR TABLE public.upgrade_items;
            GRANT SELECT ON public.upgrade_items TO upgrade_source;
        """)
        self.start_mirror('upgrade_sub', 'upgrade_mirror', 'upgrade_worker', 'upgrade_pub')
        self.wait(EQUAL, 't')
        self.sql("""
            GRANT USAGE ON SCHEMA upgrade_mirror, lake_replication TO upgrade_reader;
            GRANT SELECT ON upgrade_mirror.upgrade_items TO upgrade_reader;
            GRANT SELECT (published_lsn) ON lake_replication.checkpoints TO upgrade_reader;
            ALTER SUBSCRIPTION upgrade_sub DISABLE;
        """)
        self.wait_stopped()
        self.source_oid = int(self.value("SELECT 'public.upgrade_items'::regclass::oid"))
        before = self.evidence['before_backup'] = self.stopped_state()
        self.sql("INSERT INTO public.upgrade_items VALUES (3, 'heap only at backup')")
        self.dump_stopped_database()
        self.command(self.compose + ['exec', '-T', '-u', 'postgres', 'postgres', 'pg_dump',
                                    '--format=custom', '--table=public.upgrade_items',
                                    '--dbname=' + self.database, '--file=' + HEAP_DUMP])
        self.sql("ALTER SUBSCRIPTION upgrade_sub ENABLE")
        self.wait(EQUAL, 't')
        self.sql("ALTER SUBSCRIPTION upgrade_sub DISABLE")
        self.wait_stopped()
        after = self.evidence['original_at_rebuild'] = self.stopped_state()
        self.check('original published a later snapshot and kept its target',
                   [after['metadata'] != before['metadata'], after['target_oid']], [True, before['target_oid']])
        return before, after

    def reader_args(self, database):
        args = self.sql_args()
        args[-1] = database
        args[args.index('-U') + 1] = READER
        return args + ['-h', '127.0.0.1', '-w']

    def configure_reader(self, database, mirror):
        schema, _ = mirror.split('.')
        self.command(self.sql_args()[:-1] + [database], input=f"""
            GRANT CONNECT ON DATABASE {database} TO {READER};
            GRANT USAGE ON SCHEMA {schema} TO {READER};
            GRANT SELECT ON {mirror} TO {READER};
            ALTER ROLE {READER} IN DATABASE {database} SET search_path={schema},pg_catalog;
            ALTER ROLE {READER} IN DATABASE {database} SET default_transaction_read_only=on;
        """)
        args = self.reader_args(database)
        restrictions = self.command(args, input=f"""
            SELECT NOT rolsuper AND NOT rolreplication AND NOT rolcreaterole AND NOT rolcreatedb
               AND NOT pg_has_role(current_user,'lake_replication_worker','MEMBER')
               AND NOT has_table_privilege(current_user,'{mirror}','INSERT,UPDATE,DELETE,TRUNCATE')
            FROM pg_roles WHERE rolname=current_user;
        """)
        self.check(f'{database} reader has no administrative, worker or mirror write privileges',
                   restrictions.stdout.strip(), 't')
        for resource, statement in (
                ('application heap', 'SELECT id FROM public.upgrade_items'),
                ('replication checkpoints', 'SELECT published_lsn FROM lake_replication.checkpoints'),
                ('mirror writes', f"UPDATE {mirror} SET note='forbidden' WHERE false"),
                ('mirror schema creation', f'CREATE TABLE {schema}.forbidden(id bigint)')):
            # Explicitly allow a read-write transaction to test grants independently of the default.
            result = self.command(args, input=f'BEGIN READ WRITE; {statement}; ROLLBACK;', required=False)
            self.check(f'{database} reader is denied {resource}',
                       result.returncode != 0 and '42501:' in result.stderr, True)

    def verify_reader_route(self, phase, reader, database, mirror, expected_rows, prepared=None):
        identity, = reader.query(f"""
            SELECT jsonb_build_object('database', current_database(), 'session_user', session_user,
                'role', current_user, 'pid', pg_backend_pid(), 'schema', current_schema(),
                'read_only', current_setting('transaction_read_only'),
                'relation', to_regclass('upgrade_items')::oid,
                'expected_relation', '{mirror}'::regclass::oid,
                'prepared', EXISTS (SELECT FROM pg_prepared_statements WHERE name='read_items'))
        """)
        state = json.loads(identity)
        self.check(f'{phase} resolves the mirror as the read-only login',
                   [state['database'], state['session_user'], state['role'], state['schema'],
                    state['read_only'], state['relation'], state['prepared']],
                   [database, READER, READER, mirror.split('.')[0], 'on', state['expected_relation'],
                    prepared is not None])
        if prepared is None:
            reader.query('PREPARE read_items AS ' + ITEM_ROWS.format('upgrade_items'))
        else:
            self.check(f'{phase} retains the original physical session', state['pid'], prepared)
        rows, = reader.query('EXECUTE read_items')
        rows = json.loads(rows)
        self.check(f'{phase} returns exact rows through the prepared statement', rows, expected_rows)
        self.evidence['reader_routes'][phase] = dict(state, rows=rows)
        return state['pid']

    def rehearse_reader_routing(self, sessions, original, expected_rows):
        self.sql(f'CREATE ROLE {READER} LOGIN')
        self.configure_reader(original, MIRROR)
        self.configure_reader(REBUILD_DB, REBUILT_MIRROR)

        route = original
        old = sessions.enter_context(closing(Session(self.reader_args(route))))
        old_pid = self.verify_reader_route('original reader', old, original, MIRROR, expected_rows)

        route = REBUILD_DB
        rebuilt = sessions.enter_context(closing(Session(self.reader_args(route))))
        rebuilt_pid = self.verify_reader_route('cutover reader', rebuilt, REBUILD_DB, REBUILT_MIRROR,
                                               expected_rows)
        self.verify_reader_route('original session after cutover', old, original, MIRROR,
                                 expected_rows, prepared=old_pid)

        route = original
        rollback = sessions.enter_context(closing(Session(self.reader_args(route))))
        rollback_pid = self.verify_reader_route('rollback reader', rollback, original, MIRROR, expected_rows)
        self.verify_reader_route('rebuilt session after rollback', rebuilt, REBUILD_DB, REBUILT_MIRROR,
                                 expected_rows, prepared=rebuilt_pid)
        self.check('both route changes opened distinct physical sessions',
                   len({old_pid, rebuilt_pid, rollback_pid}), 3)
        return rebuilt, rebuilt_pid

    def rebuild(self, original_state):
        original_objects = self.object_inventory()
        self.sql(f'CREATE DATABASE {REBUILD_DB} TEMPLATE template0')
        original, self.database = self.database, REBUILD_DB
        with ExitStack() as sessions:
            sessions.callback(setattr, self, 'database', original)
            self.sql("""
                CREATE EXTENSION pg_lake CASCADE;
                CREATE EXTENSION dblink;
                CREATE EXTENSION lake_replication;
            """)
            self.command(self.compose + ['exec', '-T', '-u', 'postgres', 'postgres', 'pg_restore',
                                        '--single-transaction', '--dbname=' + REBUILD_DB, HEAP_DUMP])
            self.check('fresh database has the authoritative heap without inherited replication state',
                       self.value("""
                           SELECT EXISTS (SELECT FROM public.upgrade_items
                                         WHERE id=3 AND note='heap only at backup')
                              AND NOT EXISTS (SELECT FROM lake_replication.subscriptions)
                              AND NOT EXISTS (SELECT FROM lake_replication.worker_launch_config)
                              AND NOT EXISTS (SELECT FROM lake_replication.checkpoints)
                              AND NOT EXISTS (SELECT FROM pg_catalog.iceberg_tables)
                              AND NOT EXISTS (SELECT FROM pg_replication_slots
                                              WHERE database=current_database())
                       """), 't')
            self.sql("""
                CREATE ROLE rebuild_worker LOGIN;
                CREATE SCHEMA rebuilt_mirror;
                CREATE PUBLICATION rebuild_pub FOR TABLE public.upgrade_items;
            """)
            self.start_mirror('rebuild_sub', 'rebuilt_mirror', 'rebuild_worker', 'rebuild_pub')
            self.check('new mirror initially contains the exact restored application data',
                       self.wait(REBUILT_EQUAL, 't'), 't')
            self.check('new copy and slot belong to a fresh local binding',
                       self.wait("""
                           SELECT lake_replication.worker_binding_matches(l.subscription_id)
                               AND l.publication_mode='journaled'
                               AND l.publication_name='rebuild_pub'
                               AND p.database=current_database() AND p.active AND NOT p.temporary
                               AND p.plugin='pgoutput' AND p.invalidation_reason IS NULL
                               AND i.state='ready' AND i.rows_copied=3
                               AND i.remote_relation_id='public.upgrade_items'::regclass
                               AND o.target_oid='rebuilt_mirror.upgrade_items'::regclass
                               AND pg_relation_is_updatable(o.target_oid, true)<>0
                           FROM lake_replication.worker_launch_config l
                           JOIN lake_replication.initial_copies i USING(subscription_id)
                           JOIN lake_replication.journal_target_ownership o
                               USING(subscription_id, remote_relation_id)
                           JOIN pg_replication_slots p USING(slot_name)
                           WHERE l.slot_name='rebuild_sub'
                       """, 't'), 't')
            self.sql('SELECT lake_replication.validate_runtime_state()')
            metadata = """
                SELECT metadata_location FROM pg_catalog.iceberg_tables
                WHERE table_namespace='rebuilt_mirror' AND table_name='upgrade_items'
            """
            snapshot_metadata = self.value(metadata)
            reader, reader_pid = self.rehearse_reader_routing(sessions, original, original_state['rows'])
            before_cdc = self.value('SELECT published_lsn FROM lake_replication.checkpoints')
            self.sql("""
                BEGIN;
                UPDATE public.upgrade_items SET note='rebuilt CDC update' WHERE id=1;
                DELETE FROM public.upgrade_items WHERE id=2;
                INSERT INTO public.upgrade_items VALUES (4, 'rebuilt CDC insert');
                COMMIT;
            """)
            self.check('fresh slot publishes mixed CDC after the initial copy',
                       self.wait(REBUILT_EQUAL, 't'), 't')
            self.check('fresh publication checkpoint advances and is acknowledged by the new slot',
                       self.wait(f"""
                           SELECT c.published_lsn > '{before_cdc}'::pg_lsn
                              AND c.published_lsn = c.staged_lsn
                              AND c.acknowledged_lsn = p.confirmed_flush_lsn
                              AND c.published_lsn <= p.confirmed_flush_lsn
                           FROM lake_replication.checkpoints c
                           JOIN lake_replication.worker_launch_config l USING(subscription_id)
                           JOIN pg_replication_slots p USING(slot_name)
                           WHERE p.slot_name='rebuild_sub'
                       """, 't'), 't')
            cdc_metadata = self.value(metadata)
            self.check('CDC commits a new metadata object for the independent writable mirror',
                       cdc_metadata != snapshot_metadata, True)
            cdc_rows = json.loads(self.value(ITEM_ROWS.format('public.upgrade_items')))
            self.verify_reader_route('rebuilt session after CDC', reader, REBUILD_DB, REBUILT_MIRROR,
                                     cdc_rows, prepared=reader_pid)
            self.evidence['writable_rebuild'] = dict(
                database=REBUILD_DB, slot='rebuild_sub',
                snapshot_metadata=snapshot_metadata, cdc_metadata=cdc_metadata)
            self.sql('DROP SUBSCRIPTION rebuild_sub')
            self.check('dropping the new registration cleans up only its own slot',
                       self.wait("SELECT NOT EXISTS (SELECT FROM pg_replication_slots "
                                 "WHERE slot_name='rebuild_sub')", 't'), 't')
            self.check('new mirror retains its published data after unregistering',
                       self.value(REBUILT_EQUAL), 't')
            self.verify_reader_route('rebuilt session after unregistering', reader, REBUILD_DB,
                                     REBUILT_MIRROR, cdc_rows, prepared=reader_pid)
        self.check('writable rebuild preserves original mirror, journal checkpoint and slot',
                   self.stopped_state(), original_state)
        prefix = f'{REBUILD_DB}/rebuilt_mirror/upgrade_items/'
        inventory = self.object_inventory()
        self.check('writable rebuild leaves all other object keys, ETags and sizes unchanged',
                   [obj for obj in inventory if not obj[0].startswith(prefix)], original_objects)
        keys = {key for key, _, _ in inventory if key.startswith(prefix)}
        base = 's3://lake-push/iceberg/'
        self.check('both rebuilt metadata objects exist under the new location',
                   all(path.startswith(base) and path.removeprefix(base) in keys
                       for path in (snapshot_metadata, cdc_metadata)), True)
        self.database = RESTORE_DB
        try:
            self.check('logical clone stays fenced after the writable rebuild',
                       self.value("""
                           SELECT desired_state='stopped'
                              AND NOT lake_replication.worker_binding_matches(subscription_id)
                              AND pg_relation_is_updatable('upgrade_mirror.upgrade_items'::regclass, true)=0
                           FROM lake_replication.worker_launch_config
                           WHERE slot_name='upgrade_sub'
                       """), 't')
        finally:
            self.database = original

    def exercise(self):
        self.read_package()
        self.step('install the fresh archive', self.install)
        before, after = self.step('capture a stopped backup and drain the original mirror', self.seed_and_backup)
        self.step('restore the logical backup in a fenced clone',
                  lambda: self.rehearse_logical_restore(before, after))
        self.step('rebuild a writable mirror from the recovered application heap',
                  lambda: self.rebuild(after))


if __name__ == '__main__':
    sys.exit(IcebergRebuild().run())
