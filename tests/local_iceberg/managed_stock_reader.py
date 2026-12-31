#!/usr/bin/env python3
"""Bounded repeatable-read snapshots across installed native publications on stock pg_lake."""
import argparse
from contextlib import ExitStack, closing
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from wal_direct_reader_snapshot import EPOCH_QUERIES, MATRIX, reader_statements
from managed_stock_pg_lake import ManagedStockPgLake, STOCK_OVERRIDE
from session import Session


class ManagedStockReader(ManagedStockPgLake):
    def __init__(self, override, epochs, vacuum):
        super().__init__(override)
        self.epochs = epochs
        self.vacuum = vacuum
        self.evidence.update(scope=__doc__, requested_publications=epochs, manual_vacuum=vacuum,
                             unqualified=['connection pools', 'snapshot expiry and file removal',
                                          'external catalogs', 'hosted PostgreSQL or release compatibility'])

    def setup(self):
        self.sql('''CREATE TABLE public.a(id bigint PRIMARY KEY, note text);
            CREATE TABLE public.b (LIKE public.a INCLUDING ALL);
            INSERT INTO public.a VALUES (0, 'stable payload');
            INSERT INTO public.b TABLE public.a;
            CREATE PUBLICATION stock_reader_pub FOR TABLE public.a, public.b;
            CREATE ROLE local_source LOGIN REPLICATION;
            CREATE ROLE native_worker LOGIN;
            CREATE ROLE stock_reader LOGIN;
            GRANT SELECT ON public.a, public.b TO local_source, native_worker, stock_reader;
            CREATE SCHEMA iceberg_mirror;
        ''')
        credentials = ('LAKE_SOURCE_USER=local_source\nLAKE_DESTINATION_USER=native_worker\n'
                       'LAKE_SOURCE_TLS_MODE=disable\nLAKE_DESTINATION_TLS_MODE=disable\n')
        self.command(self.compose + ['exec', '-T', '-u', 'postgres', 'postgres', 'sh', '-ec',
                                    'umask 077; cat > /tmp/managed-stock-reader.env'], input=credentials)
        self.sql('''CREATE SUBSCRIPTION managed_native CONNECTION
            'host=127.0.0.1 port=5432 dbname=capture user=local_source sslmode=disable'
            PUBLICATION stock_reader_pub
            WITH (lake_target='iceberg', lake_native_worker='native_worker',
                  lake_target_schema='iceberg_mirror',
                  lake_credential_file='/tmp/managed-stock-reader.env');
        ''')
        subscription, mode = self.value('''SELECT subscription_id, publication_mode
            FROM lake_replication.subscriptions JOIN lake_replication.worker_launch_config USING (subscription_id)
            WHERE subscription_name='managed_native' ''').split('|')
        self.check('omitted publication mode selects native direct for both tables', mode, 'native')
        self.wait(EPOCH_QUERIES['subquery'], '0|0')
        self.equal()
        self.wait("SELECT active FROM pg_replication_slots WHERE slot_name='managed_native'", 't')
        self.check('both targets use the pg_lake Iceberg server', self.value('''
            SELECT count(*) FROM pg_foreign_table t JOIN pg_foreign_server s ON s.oid=t.ftserver
            WHERE s.srvname='pg_lake_iceberg'
              AND t.ftrelid IN ('iceberg_mirror.a'::regclass, 'iceberg_mirror.b'::regclass)'''), '2')
        self.sql('''GRANT USAGE ON SCHEMA iceberg_mirror TO stock_reader;
            GRANT SELECT ON iceberg_mirror.a, iceberg_mirror.b TO stock_reader;
        ''')
        return int(subscription)

    def reader(self, stack, pushdown, lane):
        args = self.sql_args()
        args[args.index('-U') + 1] = 'stock_reader'
        session = stack.enter_context(closing(Session(args + ['-h', '127.0.0.1'])))
        session.query("SET statement_timeout='10s'; SET idle_in_transaction_session_timeout='60s'")
        self.check(f'{pushdown}: reader is a restricted login', session.query('''
            SELECT session_user, NOT rolsuper AND NOT rolreplication
            FROM pg_roles WHERE rolname=session_user'''), ['stock_reader|t'])
        self.check(f'{pushdown}: stock statement-snapshot setting is absent', session.query(
            "SELECT current_setting('lake_direct.statement_snapshot', true) IS NULL"), ['t'])
        if pushdown == 'off':
            session.query('SET pg_lake_table.enable_full_query_pushdown=off')
        self.check(f'{pushdown}: reader full-query pushdown setting', session.query(
            'SHOW pg_lake_table.enable_full_query_pushdown'), [pushdown])
        lane['pid'], = session.query('SELECT pg_backend_pid()')
        statements = reader_statements(session, MATRIX, lane['plans'])
        for kind in ('subquery', 'prepared_subquery'):
            plan = lane['plans'][f'{kind}_iceberg_mirror'][0]['Plan']
            if pushdown == 'off':
                self.check(f'{pushdown}: {kind} uses separate foreign scans',
                           [child['Node Type'] for child in plan['Plans']], ['Foreign Scan'] * 2)
            else:
                self.check(f'{pushdown}: {kind} uses full-query pushdown',
                           plan.get('Custom Plan Provider'), 'Query Pushdown')
        return session, statements

    def read_epoch(self, session, statements, record, expected):
        for kind, (heap_sql, mirror_sql) in statements.items():
            heap = session.query(heap_sql)
            mirror = session.query(mirror_sql)
            record[kind] = dict(heap=heap, mirror=mirror)
            want = [f'{expected}|{expected}']
            if heap != want or mirror != want:
                raise AssertionError(f'{kind} at epoch {expected}: heap {heap!r}, mirror {mirror!r}')

    def vacuum_mirrors(self):
        locations = """SELECT table_name,metadata_location FROM iceberg_tables
            WHERE table_namespace='iceberg_mirror' AND table_name IN ('a','b') ORDER BY table_name"""
        before = self.value(locations).splitlines()
        self.check('both metadata locations visible before maintenance', len(before), 2)
        self.sql("""SET statement_timeout='15s'; SET lock_timeout='5s';
            VACUUM iceberg_mirror.a;
            VACUUM iceberg_mirror.b;
        """)
        after = self.value(locations).splitlines()
        self.evidence['vacuum_locations'] = dict(before=before, after=after)
        self.check('both metadata locations visible after maintenance', len(after), 2)

    def exercise(self):
        self.step('install the fresh bundle on stock pg_lake', self.install)
        subscription = self.step('bootstrap two tables with native direct', self.setup)
        stream = f'lake_direct_{subscription}.stream'
        feedback = f'''SELECT published_lsn=coalesce(replay_lsn,published_lsn)
            AND confirmed_flush_lsn=published_lsn FROM {stream} JOIN pg_replication_slots USING (slot_name)'''
        self.wait(feedback, 't')
        lanes = self.evidence['reader_lanes'] = {setting: dict(plans={}, rounds=[])
                                                 for setting in ('on', 'off')}
        publications = self.evidence['publications'] = []
        begin = 'BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY'
        with ExitStack() as stack:
            readers = {setting: self.reader(stack, setting, lane) for setting, lane in lanes.items()}
            for epoch in range(1, self.epochs + 1):
                old_receipt = self.value(f'SELECT published_lsn FROM {stream}')
                for setting, (session, statements) in readers.items():
                    # Pin on a heap before opening either foreign table in late-read rounds.
                    isolation = session.query(f'{begin}; SHOW transaction_isolation; SHOW transaction_read_only')
                    if isolation != ['repeatable read', 'on']:
                        raise AssertionError(f'{setting}: unexpected reader transaction settings {isolation!r}')
                    heap = session.query('SELECT id FROM public.a')
                    if heap != [str(epoch - 1)]:
                        raise AssertionError(f'{setting}: failed to pin epoch {epoch - 1}: {heap!r}')
                    record = dict(old_epoch=epoch - 1, first_mirror_read_after_publication=bool(epoch % 2), held={})
                    lanes[setting]['rounds'].append(record)
                    if not epoch % 2:
                        self.read_epoch(session, statements, record.setdefault('before', {}), epoch - 1)

                self.sql(f'BEGIN; UPDATE public.a SET id={epoch}; UPDATE public.b SET id={epoch}; COMMIT')
                self.wait(EPOCH_QUERIES['subquery'], f'{epoch}|{epoch}', timeout=30)
                receipt = self.value(f"SELECT published_lsn FROM {stream} WHERE published_lsn > '{old_receipt}'")
                self.check(f'native receipt advances with published epoch {epoch}', bool(receipt), True)
                publications.append(dict(epoch=epoch, published_lsn=receipt))
                if self.vacuum and epoch == self.epochs:
                    self.step('vacuum both mirrors with two older snapshots held', self.vacuum_mirrors)

                for setting, (session, statements) in readers.items():
                    self.read_epoch(session, statements, lanes[setting]['rounds'][-1]['held'], epoch - 1)
                    session.query('COMMIT')

            for setting, (session, statements) in readers.items():
                session.query(begin)
                self.read_epoch(session, statements, lanes[setting].setdefault('final', {}), self.epochs)
                session.query('COMMIT')
                self.check(f'{setting}: all reads reused the original backend',
                           session.query('SELECT pg_backend_pid()'), [lanes[setting]['pid']])
                self.check(f'{setting}: original prepared statements remain available',
                           session.query("SELECT count(*) FROM pg_prepared_statements WHERE name LIKE 'snapshot_%'"),
                           ['4'])
        self.wait(feedback, 't')
        self.evidence['final_feedback'] = self.value(f'''SELECT published_lsn, coalesce(replay_lsn,published_lsn),
            confirmed_flush_lsn FROM {stream} JOIN pg_replication_slots USING (slot_name)''')
        self.equal()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--epochs', default=12, type=int, help='source commits while both reader snapshots are held')
    parser.add_argument('--vacuum', action='store_true', help='vacuum both mirrors during the last reader round')
    args = parser.parse_args()
    epochs = args.epochs
    if not 2 <= epochs <= 40:
        parser.error('use 2..40 epochs')
    with TemporaryDirectory(prefix='lake-stock-reader-') as directory:
        override = Path(directory) / 'compose.json'
        override.write_text(json.dumps(STOCK_OVERRIDE))
        return ManagedStockReader(override, epochs, args.vacuum).run()


if __name__ == '__main__':
    sys.exit(main())
