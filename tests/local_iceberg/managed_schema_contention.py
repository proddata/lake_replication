#!/usr/bin/env python3
"""Installed native nullable appends under lock contention and a MinIO outage."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import sys
import tarfile
import time

from managed_native import ManagedNative
from managed_runtime import verify_running_image
from session import Session


class SchemaContention(ManagedNative):
    check_monitor = True
    native_options = "lake_schema_evolution='additive',"

    def provenance(self):
        super().provenance()
        with tarfile.open(self.archive) as bundle:
            revision, = [entry for entry in bundle.getmembers() if entry.name.endswith('/SOURCE_REVISION')]
            with bundle.extractfile(revision) as source:
                self.evidence['archive_source_revision'] = source.read().decode().strip()

    def install(self):
        verify_running_image(self, self.evidence['images']['PUSH_PG_LAKE_IMAGE']['id'])
        super().install()
        self.evidence['server_version'] = self.value('SELECT version()')
        self.evidence['pg_lake_version'] = self.value("SELECT extversion FROM pg_extension WHERE extname='pg_lake'")

    def drop_and_verify(self, subscription):
        self.evidence['scope'] = __doc__
        self.evidence['unqualified'].extend(['cross-table migration deadlocks',
                                            'DDL races with active publication',
                                            'external object cleanup'])
        self.stop_native()
        self.sql("""CREATE ROLE schema_owner;
            ALTER TABLE native_source OWNER TO schema_owner;
            INSERT INTO native_source VALUES (70,'before both additions')""")
        control = f'lake_direct_{subscription}'
        positions = f"""SELECT published_lsn,replay_lsn,confirmed_flush_lsn,commits,publications
            FROM {control}.stream JOIN pg_replication_slots USING(slot_name)"""
        before = self.value(positions)
        status = f'SELECT status FROM lake_replication.native_schema_status({subscription})'
        descriptors = f"""SELECT string_agg(names, ';' ORDER BY column_count)
            FROM (
                SELECT string_agg(entry->>'name', ',' ORDER BY ordinal) AS names,
                       count(*) AS column_count
                FROM {control}.accepted_descriptors
                CROSS JOIN LATERAL jsonb_array_elements(descriptor->'columns')
                    WITH ORDINALITY AS col(entry, ordinal)
                GROUP BY descriptor
            ) versions"""
        self.check('base descriptor before the migrations', self.value(descriptors), 'id,note')
        self.verify_migrations(descriptors)
        self.check('both committed appends preserve the receipt and feedback', self.value(positions), before)
        self.check('concurrent migrations leave a matching mapping', self.value(status), 'unchanged')

        self.verify_storage_outage(subscription, positions, before)
        self.check('every queued shape has an accepted descriptor', self.value(descriptors),
                   'id,note;id,note,first_detail;id,note,first_detail,second_detail;'
                   'id,note,first_detail,second_detail,outage_detail')
        self.sql("""INSERT INTO native_source VALUES (74,'after storage returned','newest',8,true);
            ALTER SUBSCRIPTION managed_native ENABLE""")
        self.native_equal()
        self.wait_feedback(subscription)
        self.check('old and new values survive WAL replay', self.value("""
            SELECT jsonb_agg(jsonb_build_array(id,first_detail,second_detail,outage_detail) ORDER BY id)
            FROM native_mirror.native_source WHERE id BETWEEN 70 AND 74"""),
                   '[[70, null, null, null], [71, "first", null, null], [72, "second", 7, null], '
                   '[73, null, null, null], [74, "newest", 8, true]]')
        self.check('replay preserves the final mapping', self.value(status), 'unchanged')
        self.verify_monitor('ok', 0)
        super().drop_and_verify(subscription)

    def verify_migrations(self, descriptors):
        def attributes(column):
            return f"""SELECT count(*) FROM pg_attribute WHERE attname='{column}' AND NOT attisdropped
                 AND attrelid IN ('native_source'::regclass,'native_mirror.native_source'::regclass)"""

        with closing(Session(self.sql_args())) as reader:
            reader.query('BEGIN; SELECT id FROM native_mirror.native_source LIMIT 0')
            blocked = self.sql("""SET SESSION AUTHORIZATION schema_owner; SET lock_timeout='500ms';
                ALTER TABLE native_source ADD COLUMN blocked_detail text""", required=False)
            self.evidence['mirror_lock_error'] = blocked.stderr
            self.check('a mirror reader makes the source append honor lock_timeout',
                       blocked.returncode != 0 and '55P03' in blocked.stderr and
                       'native_mirror.native_source' in blocked.stderr, True)
            self.check('lock timeout rolls back both catalogs', self.value(attributes('blocked_detail')), '0')
            self.check('lock timeout preserves descriptor history', self.value(descriptors), 'id,note')

        with (closing(Session(self.sql_args())) as first,
              closing(Session(self.sql_args())) as second,
              ThreadPoolExecutor(max_workers=1) as executor):
            first_pid, = first.query("SET SESSION AUTHORIZATION schema_owner; SELECT pg_backend_pid()")
            second_pid, = second.query("SET SESSION AUTHORIZATION schema_owner; SELECT pg_backend_pid()")
            first.query("""BEGIN; ALTER TABLE native_source ADD COLUMN first_detail text;
                INSERT INTO native_source VALUES (71,'first migration','first')""")
            pending = executor.submit(second.query, """
                SET lock_timeout='15s'; BEGIN;
                ALTER TABLE native_source ADD COLUMN second_detail integer;
                INSERT INTO native_source VALUES (72,'second migration','second',7);
                COMMIT
            """)
            try:
                self.wait(f"""SELECT {int(first_pid)} = ANY(pg_blocking_pids({int(second_pid)}))
                        AND EXISTS (SELECT FROM pg_locks WHERE pid={int(second_pid)}
                            AND relation='native_source'::regclass
                            AND mode='AccessExclusiveLock' AND NOT granted)""", 't', timeout=8)
                self.check('separate migration waits on the first source lock', pending.done(), False)
                self.check('neither catalog exposes the uncommitted addition',
                           self.value(attributes('first_detail')), '0')
                self.check('descriptor updates are invisible before commit', self.value(descriptors), 'id,note')
            finally:
                first.query('COMMIT')
            pending.result(timeout=20)
        self.check('source and mirror expose the first addition', self.value(attributes('first_detail')), '2')
        self.check('source and mirror expose the second addition', self.value(attributes('second_detail')), '2')
        self.check('concurrent migrations preserve both exact prior column lists', self.value(descriptors),
                   'id,note;id,note,first_detail;id,note,first_detail,second_detail')

    def verify_storage_outage(self, subscription, positions, before):
        control = f'lake_direct_{subscription}'
        # Catalog-only reads remain available while the object store is stopped.
        state = f"""SELECT jsonb_build_object(
                'status', (SELECT status FROM lake_replication.native_schema_status({subscription})),
                'mapping', (SELECT to_jsonb(m) FROM {control}.mapping m),
                'history', (SELECT jsonb_agg(descriptor ORDER BY descriptor) FROM {control}.descriptor_history),
                'iceberg_metadata', (SELECT to_jsonb(t) FROM lake_iceberg.tables_internal t
                    WHERE table_name='native_mirror.native_source'::regclass),
                'columns', (SELECT count(*) FROM pg_attribute WHERE attname='outage_detail'
                    AND NOT attisdropped AND attrelid IN
                        ('native_source'::regclass,'native_mirror.native_source'::regclass)))"""
        append = """SET SESSION AUTHORIZATION schema_owner; SET statement_timeout='20s';
            ALTER TABLE native_source ADD COLUMN outage_detail boolean"""
        snapshot = self.value(state)
        try:
            self.command(self.compose + ['stop', 'storage'], timeout=30)
            running = self.command(self.compose + ['ps', '--services', '--status', 'running']).stdout.splitlines()
            self.check('fixture object storage is offline', 'storage' in running, False)
            self.sql("INSERT INTO native_source VALUES (73,'while storage was offline',NULL,NULL)")
            self.check('heap DML commits while storage is offline', self.value(
                'SELECT count(*) FROM native_source WHERE id=73'), '1')
            started = time.monotonic()
            result = self.sql(append, required=False)
            self.evidence['outage_ddl'] = dict(returncode=result.returncode, stderr=result.stderr,
                                               seconds=time.monotonic() - started)
            self.check('object storage failure rejects the DDL',
                       result.returncode != 0 and '08006' in result.stderr and
                       'HTTP PUT' in result.stderr and '/lake-push/iceberg/' in result.stderr, True)
            self.check('storage failure preserves catalogs, mapping, history and Iceberg metadata pointers',
                       self.value(state), snapshot)
            self.check('storage failure preserves the receipt and feedback', self.value(positions), before)
        finally:
            self.command(self.compose + ['start', 'storage'], timeout=30)
        self.sql(append)
        self.check('retry succeeds without moving the receipt or feedback', self.value(positions), before)


if __name__ == '__main__':
    sys.exit(SchemaContention().run())
