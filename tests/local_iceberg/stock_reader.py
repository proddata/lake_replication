#!/usr/bin/env python3
"""Compare stock pg_lake cross-table readers on the disposable local fixture."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
import sys
from threading import Event

from wal_direct_reader_snapshot import MATRIX, consistent_epoch, reader_statements
from probe import LocalIcebergProbe
from session import Session

ISOLATIONS = ('read committed', 'repeatable read')


class StockReaderProbe(LocalIcebergProbe):
    def __init__(self, iterations, disable_full_pushdown):
        super().__init__()
        self.iterations = iterations
        self.disable_full_pushdown = disable_full_pushdown
        self.evidence.update(scope=__doc__, iterations_per_isolation=iterations,
                             unqualified=['replication workers', 'installed release paths',
                                          'upstream default-branch runtime', 'external catalogs'])

    def writer_commit(self, writer, epoch):
        updates = ''.join(f'UPDATE {schema}.{table} SET id={epoch};'
                          for schema in ('public', 'iceberg_mirror') for table in ('a', 'b'))
        writer.query('BEGIN;' + updates + 'COMMIT')

    def pinned_snapshot(self, reader, writer, isolation, epoch, statements):
        """Start the reader before a commit and open the mirrors after it."""
        reader.query(f'BEGIN ISOLATION LEVEL {isolation} READ ONLY')
        self.check(f'{isolation} reader isolation and read-only mode', reader.query(
            'SHOW transaction_isolation; SHOW transaction_read_only'), [isolation, 'on'])
        self.check(f'{isolation} establishes the old epoch on a heap',
                   reader.query('SELECT id FROM public.a'), [str(epoch)])
        self.writer_commit(writer, epoch + 1)
        visible = epoch if isolation == 'repeatable read' else epoch + 1
        held = {kind: [reader.query(sql) for sql in pair] for kind, pair in statements.items()}
        reader.query('COMMIT')
        fresh = {kind: [reader.query(sql) for sql in pair] for kind, pair in statements.items()}
        self.evidence.setdefault('reads_across_commit', {})[isolation] = dict(held=held, fresh=fresh)
        for kind in MATRIX:
            self.check(f'{isolation} {kind} sees expected epoch while reader transaction stays open',
                       held[kind], [[f'{visible}|{visible}']] * 2)
            self.check(f'{isolation} {kind} sees new epoch after reader commit',
                       fresh[kind], [[f'{epoch + 1}|{epoch + 1}']] * 2)

    def concurrent_reads(self, reader, writer, isolation, epoch, statements):
        stop = Event()
        committed = []

        def write():
            for next_epoch in range(epoch + 1, epoch + self.iterations * 2 + 1):
                if stop.is_set():
                    break
                self.writer_commit(writer, next_epoch)
                committed.append(next_epoch)

        counts = {kind: dict(reads=0, skews=0, first_skew=None, first_epoch=None, last_epoch=None)
                  for kind in MATRIX}
        outcome = dict(by_query=counts)
        self.evidence.setdefault('concurrent_reads', {})[isolation] = outcome
        with ThreadPoolExecutor(max_workers=1) as executor:
            result = executor.submit(write)
            try:
                for number in range(self.iterations):
                    if result.done():
                        result.result()
                    kind = MATRIX[number % len(MATRIX)]
                    heap_sql, native_sql = statements[kind]
                    reader.query(f'BEGIN ISOLATION LEVEL {isolation} READ ONLY')
                    commits_before = len(committed)
                    native = reader.query(native_sql)
                    commits_after = len(committed)
                    heap = reader.query(heap_sql)
                    reader.query('COMMIT')
                    heap_epoch = consistent_epoch(heap)
                    if heap_epoch is None:
                        raise AssertionError(f'{isolation} {kind} heap control returned {heap!r}')
                    native_epoch = consistent_epoch(native)
                    query = counts[kind]
                    query['reads'] += 1
                    if native_epoch is None:
                        query['skews'] += 1
                        if query['first_skew'] is None:
                            query['first_skew'] = dict(read=number + 1, native=native, heap=heap,
                                writer_commits_before=commits_before, writer_commits_after=commits_after)
                    else:
                        if query['first_epoch'] is None:
                            query['first_epoch'] = native_epoch
                        query['last_epoch'] = native_epoch
                    if isolation == 'repeatable read' and native_epoch != heap_epoch:
                        self.check(f'{isolation} {kind} native and heap epochs agree', native, heap)
            finally:
                stop.set()
            result.result()
        outcome['writer_commits'] = len(committed)
        self.check(f'{isolation} writer committed while reader ran', bool(committed), True)
        for kind, query in counts.items():
            self.check(f'{isolation} {kind} observed advancing epochs',
                       query['first_epoch'] is not None and query['last_epoch'] > query['first_epoch'], True)
            self.check(f'{isolation} {kind} sees the final heap and mirror epoch',
                       [reader.query(sql) for sql in statements[kind]], [[f'{committed[-1]}|{committed[-1]}']] * 2)
        return committed[-1]

    def exercise(self):
        runtime_command = r'''
            git -C /opt/pg_lake rev-parse HEAD
            git -C /opt/pg_lake diff --exit-code HEAD -- pg_lake_table pg_lake_iceberg
            if [ -d /usr/share/pg_lake ]; then
                test -z "$(find /usr/share/pg_lake -maxdepth 1 -name 'lake-*.json' -print)"
            fi
            sha256sum "$(pg_config --pkglibdir)/pg_lake_table.so"
        '''
        runtime = self.command(self.compose + ['exec', '-T', 'postgres', 'sh', '-ec', runtime_command])
        source, library = runtime.stdout.splitlines()
        self.check('fixture image contains its declared pg_lake source revision', source,
                   self.command(['docker', 'image', 'inspect', '--format',
                       '{{ index .Config.Labels "org.opencontainers.image.revision" }}',
                       os.environ['PUSH_PG_LAKE_IMAGE']]).stdout.strip())
        self.check('statement snapshot setting is absent from the stock runtime', self.value(
                   "SELECT current_setting('lake_direct.statement_snapshot', true) IS NULL"), 't')
        self.check('fixture uses the local PostgreSQL catalog', self.value('''
                   SELECT current_setting('pg_lake_iceberg.default_catalog') || ':' ||
                          current_setting('pg_lake_iceberg.enable_object_store_catalog')'''), 'postgres:off')
        self.check('fixture has no subscriptions or replication slots', self.value(
                   'SELECT (SELECT count(*) FROM pg_subscription) + (SELECT count(*) FROM pg_replication_slots)'), '0')
        self.evidence.update(runtime_source=source, pg_lake_table_so_sha256=library.split()[0],
                             postgres=self.value('SELECT version()'),
                             pg_lake=self.value("SELECT extversion FROM pg_extension WHERE extname='pg_lake'"))
        self.sql('''CREATE TABLE public.a(id bigint PRIMARY KEY,note text);
            CREATE TABLE public.b (LIKE public.a INCLUDING ALL);
            CREATE SCHEMA iceberg_mirror;
            CREATE TABLE iceberg_mirror.a(id bigint NOT NULL,note text) USING iceberg;
            CREATE TABLE iceberg_mirror.b(id bigint NOT NULL,note text) USING iceberg;
            ALTER FOREIGN TABLE iceberg_mirror.a OPTIONS (ADD autovacuum_enabled 'false');
            ALTER FOREIGN TABLE iceberg_mirror.b OPTIONS (ADD autovacuum_enabled 'false');
            INSERT INTO public.a VALUES (0, 'stable payload');
            INSERT INTO public.b TABLE public.a;
            INSERT INTO iceberg_mirror.a TABLE public.a;
            INSERT INTO iceberg_mirror.b TABLE public.b;
            CREATE ROLE stock_reader LOGIN;
            GRANT USAGE ON SCHEMA iceberg_mirror TO stock_reader;
            GRANT SELECT ON public.a,public.b,iceberg_mirror.a,iceberg_mirror.b TO stock_reader;
        ''')
        reader_args = self.sql_args()
        reader_args[reader_args.index('-U') + 1] = 'stock_reader'
        reader_args += ['-h', '127.0.0.1']
        reader = Session(reader_args)
        writer = Session(self.sql_args())
        try:
            for session in (reader, writer):
                session.query("SET statement_timeout='10s'; SET idle_in_transaction_session_timeout='20s'")
            self.check('reader connects with its own limited role', reader.query('SELECT current_user'),
                       ['stock_reader'])
            if self.disable_full_pushdown:
                reader.query('SET pg_lake_table.enable_full_query_pushdown = off')
            pushdown = reader.query('SHOW pg_lake_table.enable_full_query_pushdown')
            self.evidence['reader_full_query_pushdown'] = pushdown[0]
            self.check('reader full-query pushdown matches the requested plan lane', pushdown,
                       ['off' if self.disable_full_pushdown else 'on'])
            plans = self.evidence.setdefault('plans', {})
            statements = reader_statements(reader, MATRIX, plans)
            plan = plans['subquery_iceberg_mirror'][0]['Plan']
            if self.disable_full_pushdown:
                self.check('mirror subquery has two separate foreign scans',
                           [child['Node Type'] for child in plan['Plans']], ['Foreign Scan'] * 2)
            else:
                self.check('mirror subquery uses full-query pushdown', plan.get('Custom Plan Provider'),
                           'Query Pushdown')
            epoch = 0
            for isolation in ISOLATIONS:
                self.pinned_snapshot(reader, writer, isolation, epoch, statements)
                epoch = self.concurrent_reads(reader, writer, isolation, epoch + 1, statements)
                self.equal()
        finally:
            writer.close()
            reader.close()
        print(json.dumps(self.evidence['concurrent_reads'], indent=2), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--iterations', type=int, default=200, help='reads per isolation level')
    parser.add_argument('--disable-full-pushdown', action='store_true',
                        help='exercise separate foreign scans in the reader sessions')
    args = parser.parse_args()
    if not 40 <= args.iterations <= 1000 or args.iterations % len(MATRIX):
        parser.error('use 40..1000 reads per isolation level in multiples of four')
    sys.exit(StockReaderProbe(args.iterations, args.disable_full_pushdown).run())
