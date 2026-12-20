#!/usr/bin/env python3
"""Installed reader cutover and rollback between direct and journaled mirrors."""
from contextlib import closing
import json
import sys
import tarfile

from managed_native import ManagedNative
from managed_runtime import (configure_ordered_projection, library_hashes, verify_projection_setting,
                             verify_reader_runtime)
from probe import ROOT
from session import Session


def rows_query(schema=''):
    prefix = f'{schema}.' if schema else ''
    return f'''SELECT jsonb_build_array(
        (SELECT coalesce(jsonb_agg(jsonb_build_array(id,note) ORDER BY id,note),'[]') FROM {prefix}a),
        (SELECT coalesce(jsonb_agg(jsonb_build_array(id,note) ORDER BY id,note),'[]') FROM {prefix}b))'''


class PilotRehearsal(ManagedNative):
    def provenance(self):
        super().provenance()
        if not self.candidate_image:
            with tarfile.open(self.archive) as bundle:
                revision, = [name for name in bundle.getnames() if name.endswith('/SOURCE_REVISION')]
                with bundle.extractfile(revision) as entry:
                    self.evidence['archive_source_revision'] = entry.read().decode().strip()
            self.check('archive identifies the fixture base source revision',
                       self.evidence['archive_source_revision'], self.evidence['source_commit'])
        self.evidence['pg_lake_revision'] = self.command(
            ['git', '-C', str(ROOT), 'rev-parse', 'HEAD:vendor/pg_lake']).stdout.strip()

    def exercise(self):
        self.evidence.update(reader_routes=[], boundaries={}, slots={})
        self.evidence['unqualified'].extend(['external routing or connection pools',
                                             'concurrent load during cutover'])
        self.step('install the fresh candidate', self.install)
        self.verify_reader_runtime()
        self.setup(mirror=False)
        self.sql('''CREATE ROLE native_worker LOGIN;
            GRANT SELECT ON a,b TO native_worker;
            CREATE SCHEMA native_mirror;''')
        if self.candidate_image:
            configure_ordered_projection(self, enable=True)
        self.command(self.compose + ['exec', '-T', '-u', 'postgres', 'postgres', 'sh', '-ec',
                                    'umask 077; cat > /tmp/managed-native.env'],
                     input=chr(10).join(('LAKE_DESTINATION_USER=native_worker',
                                        'LAKE_DESTINATION_TLS_MODE=disable', '')))
        self.sql('''CREATE SUBSCRIPTION managed_native CONNECTION
              'host=127.0.0.1 port=5432 dbname=capture user=local_source sslmode=disable'
              PUBLICATION local_iceberg_pub WITH (lake_target='iceberg',
                lake_native_worker='native_worker',lake_target_schema='native_mirror',
                lake_credential_file='/tmp/managed-native.env')''')
        self.wait("SELECT active FROM pg_replication_slots WHERE slot_name='managed_native'", 't')
        self.start_subscription()
        self.wait_initial_copy()
        self.native_id = self.subscription_id('managed_native')
        self.journal_id = self.subscription_id('local_iceberg')
        initial_rows = json.loads(self.value(rows_query('public')))
        for schema in ('native_mirror', 'iceberg_mirror'):
            self.check('populated snapshot in ' + schema,
                       json.loads(self.value(rows_query(schema))), initial_rows)
        self.configure_reader()

        xid = self.mutate('''UPDATE a SET note='before cutover' WHERE id=1;
            INSERT INTO a VALUES (3,'on both routes');
            DELETE FROM b WHERE id=2;
            INSERT INTO b VALUES (4,NULL)''')
        before = self.verify_boundary('before_cutover', xid, 1)
        self.route_to('native_mirror')
        with closing(self.open_reader()) as original:
            self.verify_route('original_direct_reader', original, 'native_mirror', before)
            self.route_to('iceberg_mirror')
            with closing(self.open_reader()) as journal:
                self.verify_route('cutover_to_journaled', journal, 'iceberg_mirror', before)
                self.verify_route('existing_session_keeps_original_route', original, 'native_mirror', before)
                self.verify_and_rollback(journal, before)

    def verify_reader_runtime(self):
        self.evidence['postgresql_version'] = self.value('SHOW server_version')
        lines = self.command(self.compose + ['exec', '-T', 'postgres', 'sh', '-ec',
            'cd "$(pg_config --pkglibdir)" && sha256sum pg_lake*.so']).stdout.splitlines()
        libraries = library_hashes(lines)
        self.evidence['runtime_library_sha256'] = {f'{name}.so': digest for name, digest in libraries.items()}
        self.evidence['reader_runtime'] = (self.evidence['reader_snapshot_runtime'] if self.candidate_image else
                                           verify_reader_runtime(self, libraries))

    def subscription_id(self, name):
        return int(self.value(f"SELECT subscription_id FROM lake_replication.subscriptions "
                              f"WHERE subscription_name='{name}'"))

    def configure_reader(self):
        self.check('independent registrations own the exact mirror targets', self.value(f'''
            SELECT (SELECT count(*)=2 FROM lake_replication.native_target_identity
                    WHERE subscription_id={self.native_id}
                      AND target_oid IN ('native_mirror.a'::regclass,'native_mirror.b'::regclass))
               AND (SELECT count(*)=2 FROM lake_replication.journal_target_ownership
                    WHERE subscription_id={self.journal_id}
                      AND target_oid IN ('iceberg_mirror.a'::regclass,'iceberg_mirror.b'::regclass))
               AND (SELECT publication_mode='native' FROM lake_replication.worker_launch_config
                    WHERE subscription_id={self.native_id})
               AND (SELECT publication_mode='journaled' FROM lake_replication.worker_launch_config
                    WHERE subscription_id={self.journal_id})'''), 't')
        self.sql('''CREATE ROLE pilot_reader LOGIN;
            GRANT USAGE ON SCHEMA native_mirror,iceberg_mirror TO pilot_reader;
            GRANT SELECT ON native_mirror.a,native_mirror.b,iceberg_mirror.a,iceberg_mirror.b TO pilot_reader;
            ALTER ROLE pilot_reader IN DATABASE capture SET default_transaction_read_only=on;
            ALTER ROLE pilot_reader IN DATABASE capture SET lake_direct.statement_snapshot='on';''')
        self.check('consumer lacks heap reads and mirror write privileges', self.value('''
            SELECT NOT r.rolsuper AND NOT r.rolreplication AND NOT pg_has_role(r.rolname,'lake_replication_worker','MEMBER')
                AND NOT has_table_privilege(r.rolname,'public.a','SELECT')
                AND NOT has_table_privilege(r.rolname,'public.b','SELECT')
                AND NOT EXISTS (SELECT FROM unnest(ARRAY[
                    'native_mirror.a','native_mirror.b','iceberg_mirror.a','iceberg_mirror.b']) t(name)
                    WHERE has_table_privilege(r.rolname,t.name,'INSERT,UPDATE,DELETE,TRUNCATE'))
            FROM pg_roles r WHERE rolname='pilot_reader' '''), 't')

    def route_to(self, schema):
        self.sql(f'ALTER ROLE pilot_reader IN DATABASE capture SET search_path={schema},pg_catalog')

    def open_reader(self):
        args = self.sql_args()
        args[args.index('-U') + 1] = 'pilot_reader'
        reader = Session(args)
        try:
            if self.candidate_image:
                verify_projection_setting(self, reader, 'pilot_reader', 'off')
            return reader
        except Exception:
            reader.close()
            raise

    def verify_route(self, phase, reader, schema, expected):
        identity = json.loads(reader.query('''SELECT jsonb_build_object('role',current_user,
            'schema',current_schema(),'pid',pg_backend_pid(),
            'read_only',current_setting('transaction_read_only'),
            'statement_snapshot',current_setting('lake_direct.statement_snapshot'))''')[0])
        self.evidence['reader_routes'].append(dict(phase=phase, **identity))
        self.check(phase + ' read-only routing',
                   [identity[key] for key in ('role', 'schema', 'read_only', 'statement_snapshot')],
                   ['pilot_reader', schema, 'on', 'on'])
        self.check(phase + ' exact rows', json.loads(reader.query(rows_query())[0]), expected)

    def mutate(self, changes):
        return int(self.value(f'BEGIN; {changes}; SELECT pg_current_xact_id()::text; COMMIT;'))

    def durable_journal(self, xid):
        progress = f'''SELECT c.published_lsn,c.staged_lsn,r.confirmed_flush_lsn,t.end_lsn,
                   r.active,r.restart_lsn,
                   r.confirmed_flush_lsn BETWEEN t.end_lsn AND c.staged_lsn
                   AND c.published_lsn>=t.end_lsn AND t.state='published' AS drained
            FROM lake_replication.checkpoints c
            JOIN lake_replication.transactions t USING(subscription_id)
            JOIN lake_replication.subscriptions s USING(subscription_id)
            JOIN pg_replication_slots r USING(slot_name)
            WHERE c.subscription_id={self.journal_id} AND t.xid={xid}'''
        self.wait(f'SELECT active AND drained FROM ({progress}) p', 't')
        return json.loads(self.value(f'SELECT to_jsonb(p) FROM ({progress}) p'))

    def verify_boundary(self, phase, xid, native_commits):
        self.wait(f'SELECT commits FROM lake_direct_{self.native_id}.stream', str(native_commits))
        self.wait_feedback(self.native_id)
        journal = self.durable_journal(xid)
        self.check(phase + ' journal feedback covers the source transaction',
                   journal['drained'] and journal['active'], True)
        expected = json.loads(self.value(rows_query('public')))
        for schema in ('native_mirror', 'iceberg_mirror'):
            self.check(phase + ' exact source contents in ' + schema,
                       json.loads(self.value(rows_query(schema))), expected)
        self.evidence['boundaries'][phase] = dict(
            xid=xid, native=dict(commits=native_commits, **json.loads(self.evidence['native_progress'])),
            journal=journal, rows=expected)
        return expected

    def slot_state(self):
        return json.loads(self.value('''SELECT coalesce(jsonb_object_agg(slot_name,jsonb_build_object(
            'active',active,'restart_lsn',restart_lsn,'confirmed_flush_lsn',confirmed_flush_lsn,
            'wal_status',wal_status,'invalidation_reason',invalidation_reason)),'{}')
            FROM pg_replication_slots WHERE slot_name IN ('managed_native','local_iceberg')'''))

    def verify_and_rollback(self, journal, before):
        self.sql('ALTER SUBSCRIPTION managed_native DISABLE')
        self.wait("SELECT NOT active FROM pg_replication_slots WHERE slot_name='managed_native'", 't')
        retained = self.slot_state()
        self.evidence['slots']['direct_stopped'] = retained
        xid = self.mutate('''UPDATE a SET note=NULL WHERE id=3;
            INSERT INTO b VALUES (5,'arrived during journal routing')''')
        self.durable_journal(xid)
        expected = json.loads(self.value(rows_query('public')))
        self.verify_route('journaled_reader_during_direct_stop', journal, 'iceberg_mirror', expected)
        now = self.slot_state()
        self.evidence['slots']['after_journal_only_commit'] = now
        keys = ('active', 'restart_lsn', 'confirmed_flush_lsn', 'invalidation_reason')
        self.check('parked direct slot retains restart and feedback positions',
                   [now['managed_native'][key] for key in keys],
                   [False, retained['managed_native']['restart_lsn'],
                    retained['managed_native']['confirmed_flush_lsn'], None])
        self.check('stopped direct mirror retains pre-cutover rows',
                   json.loads(self.value(rows_query('native_mirror'))), before)

        self.sql('ALTER SUBSCRIPTION managed_native ENABLE')
        expected = self.verify_boundary('before_rollback', xid, 2)
        self.route_to('native_mirror')
        with closing(self.open_reader()) as direct:
            self.verify_route('rollback_to_original_direct', direct, 'native_mirror', expected)
            self.verify_route('old_journaled_session_survives_reader_rollback', journal, 'iceberg_mirror', expected)
            self.verify_cleanup(direct, journal, expected)

    def verify_cleanup(self, direct, journal, expected):
        self.evidence['slots']['after_rollback'] = self.slot_state()
        self.sql('DROP SUBSCRIPTION local_iceberg')
        self.evidence['slots']['after_journal_drop'] = self.slot_state()
        self.check('journal cleanup leaves the direct slot',
                   list(self.evidence['slots']['after_journal_drop']), ['managed_native'])
        self.check('journal cleanup releases only its launch configuration and target claims', self.value(f'''
            SELECT NOT EXISTS (SELECT FROM lake_replication.worker_launch_config
                               WHERE subscription_id={self.journal_id})
               AND NOT EXISTS (SELECT FROM lake_replication.journal_target_ownership
                               WHERE subscription_id={self.journal_id})
               AND EXISTS (SELECT FROM lake_replication.native_registration
                           WHERE subscription_id={self.native_id})'''), 't')
        self.verify_route('journaled_mirror_preserved_after_drop', journal, 'iceberg_mirror', expected)
        self.sql('DROP SUBSCRIPTION managed_native')
        self.evidence['slots']['after_final_drop'] = self.slot_state()
        self.check('both fixture slots are removed', self.evidence['slots']['after_final_drop'], {})
        self.check('direct cleanup removes its registration, control schema and claims', self.value(f'''
            SELECT NOT EXISTS (SELECT FROM lake_replication.native_registration
                               WHERE subscription_id={self.native_id})
               AND NOT EXISTS (SELECT FROM lake_replication.native_target_identity
                               WHERE subscription_id={self.native_id})
               AND to_regnamespace('lake_direct_{self.native_id}') IS NULL'''), 't')
        self.verify_route('direct_mirror_preserved_after_drop', direct, 'native_mirror', expected)


if __name__ == '__main__':
    sys.exit(PilotRehearsal().run())
