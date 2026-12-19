#!/usr/bin/env python3
"""Diagnose single-statement native reader snapshots independently of WAL publication."""
import argparse
import json
import os
import sys
import threading
import time

from wal_direct_selective_repeat import READ_QUERY
from wal_direct import DirectProbe
from session import Session

DETAIL_QUERY = READ_QUERY[:READ_QUERY.rindex(' SELECT a.n=')] + """
 SELECT json_build_object('consistent',a.n=b.n AND a.ids=b.ids AND a.updated=b.updated,
 'a',row_to_json(a),'b',row_to_json(b))::text FROM a,b"""


# Join on the stable payload so different epochs remain visible in the result.
EPOCH_QUERIES = {
    'join': 'SELECT a.id,b.id FROM iceberg_mirror.a a JOIN iceberg_mirror.b b ON a.note=b.note',
    'subquery': 'SELECT (SELECT id FROM iceberg_mirror.a),(SELECT id FROM iceberg_mirror.b)',
}
MATRIX = tuple(EPOCH_QUERIES) + tuple('prepared_' + name for name in EPOCH_QUERIES)


def reader_statements(reader, modes, plans):
    statements = {}
    for kind in modes:
        query = EPOCH_QUERIES[kind.removeprefix('prepared_')]
        pair = []
        for schema in ('public', 'iceberg_mirror'):
            sql = query.replace('iceberg_mirror.', schema + '.')
            if kind.startswith('prepared_'):
                name = f'snapshot_{schema}_{kind}'
                reader.query(f'PREPARE {name} AS {sql}')
                sql = f'EXECUTE {name}'
            plan = reader.query('EXPLAIN(VERBOSE,FORMAT JSON) ' + sql)
            plans[f'{kind}_{schema}'] = json.loads('\n'.join(plan))
            pair.append(sql)
        statements[kind] = pair
    return statements


def consistent_epoch(rows):
    # psql -At emits one pair. Reject zero rows, duplicate rows and NULLs.
    if len(rows) == 1:
        parts = rows[0].split('|')
        if len(parts) == 2 and parts[0].isdecimal() and parts[0] == parts[1]:
            return int(parts[0])
    return None


class ReaderSnapshotProbe(DirectProbe):
    def __init__(self, isolation='read committed', iterations=500, query_mode='alternate',
                 statement_snapshot=False, require_consistent=False):
        super().__init__()
        self.isolation = isolation
        self.iterations = iterations
        self.query_mode = query_mode
        self.statement_snapshot = statement_snapshot
        self.require_consistent = require_consistent
        self.modes = MATRIX if query_mode == 'matrix' else ((query_mode,) if query_mode in MATRIX else ())
        self.evidence.update(scope=__doc__, isolation=isolation, requested_reads=iterations, query_mode=query_mode,
            methodology='Fresh private native tables, one row each. A persistent writer commits matching '
                'epochs to two heaps and two Iceberg mirrors in one transaction; no WAL publisher runs. '
                'Native per-table autovacuum is disabled. Compare epochs within each statement. '
                'The separate heap control can see a different epoch at READ COMMITTED.')

    def exercise(self):
        self.bootstrap()
        code = """import hashlib,json,subprocess
from pathlib import Path
p=Path('/usr/share/pg_lake/lake-direct-read-snapshot.json')
lib=Path(subprocess.check_output(['/usr/bin/pg_config','--pkglibdir'],text=True).strip())/'pg_lake_table.so'
print(json.dumps(dict(marker=json.loads(p.read_text()) if p.exists() else None,
 table_so_sha256=hashlib.sha256(lib.read_bytes()).hexdigest())))"""
        runtime = json.loads(self.command(['docker', 'run', '--rm', '--entrypoint', 'python3',
            os.environ['PUSH_PG_LAKE_IMAGE'], '-c', code]).stdout)
        self.evidence['reader_snapshot_runtime'] = runtime
        if self.statement_snapshot and not runtime['marker']:
            raise RuntimeError('statement-snapshot experiment requires its native marker')
        self.sql("ALTER DATABASE capture SET lake_direct.statement_snapshot='"
                 + ('on' if self.statement_snapshot else 'off') + "'")
        self.evidence['statement_snapshot_observed'] = self.value('SHOW lake_direct.statement_snapshot')
        self.check('requested statement snapshot setting is active',
                   self.evidence['statement_snapshot_observed'], 'on' if self.statement_snapshot else 'off')
        self.sql("""ALTER FOREIGN TABLE iceberg_mirror.a OPTIONS(ADD autovacuum_enabled 'false');
         ALTER FOREIGN TABLE iceberg_mirror.b OPTIONS(ADD autovacuum_enabled 'false');
         BEGIN;INSERT INTO a VALUES(0,repeat('u',256),NULL);INSERT INTO b VALUES(0,repeat('u',256));
         INSERT INTO iceberg_mirror.a VALUES(0,repeat('u',256),NULL);
         INSERT INTO iceberg_mirror.b VALUES(0,repeat('u',256));COMMIT""")
        self.evidence['selective_stats_observed'] = self.value("SELECT coalesce(current_setting('lake_direct.selective_stats',true),'off')")
        self.evidence['plans'] = {name: json.loads(self.value('EXPLAIN(VERBOSE,FORMAT JSON) ' + query))
                                 for name, query in [('original', READ_QUERY), ('detailed', DETAIL_QUERY)]}
        stop = threading.Event()
        errors = []
        committed = []

        def write():
            session = None
            try:
                session = Session(self.sql_args())
                session.query("SET application_name='native_snapshot_writer';SET statement_timeout='10s'")
                for epoch in range(1, self.iterations * 2 + 1):
                    if stop.is_set():
                        break
                    session.query('BEGIN;' + ''.join(f'UPDATE {table} SET id={epoch};'
                        for table in ['public.a', 'public.b', 'iceberg_mirror.a', 'iceberg_mirror.b']) + 'COMMIT')
                    committed.append(epoch)
            except Exception as error:
                errors.append(str(error))
            finally:
                if session:
                    session.close()

        writer = threading.Thread(target=write)
        reader = Session(self.sql_args())
        outcomes = dict(native_reads=0, heap_reads=0, first_skew=None)
        self.evidence['reader_outcomes'] = outcomes
        started = time.monotonic()
        try:
            reader.query("SET application_name='native_snapshot_reader';SET statement_timeout='10s'")
            statements = reader_statements(reader, self.modes, self.evidence['plans'])
            if self.modes:
                outcomes['by_query'] = {kind: dict(reads=0, first_epoch=None, last_epoch=None)
                                        for kind in self.modes}
            writer.start()
            for number in range(self.iterations):
                if errors:
                    raise RuntimeError('native writer failed: ' + errors[0])
                reader.query('BEGIN ISOLATION LEVEL ' + self.isolation + ' READ ONLY')
                try:
                    if self.modes:
                        kind = self.modes[number % len(self.modes)]
                        heap_sql, native_sql = statements[kind]
                        heap = reader.query(heap_sql)
                        outcomes['heap_reads'] += 1
                        if consistent_epoch(heap) is None:
                            raise RuntimeError(f'ordinary heap {kind} is inconsistent: {heap!r}')
                        rows = reader.query(native_sql)
                        outcomes['native_reads'] += 1
                        counts = outcomes['by_query'][kind]
                        counts['reads'] += 1
                        epoch = consistent_epoch(rows)
                        if epoch is None:
                            outcomes['first_skew'] = dict(read=number, kind=kind, rows=rows,
                                heap_rows=heap, completed_writer_transactions=len(committed))
                            break
                        if counts['first_epoch'] is None:
                            counts['first_epoch'] = epoch
                        counts['last_epoch'] = epoch
                        continue
                    heap = reader.query(READ_QUERY.replace('iceberg_mirror.', 'public.'))
                    outcomes['heap_reads'] += 1
                    if heap != ['t']:
                        raise RuntimeError('ordinary heap statement is inconsistent: ' + repr(heap))
                    detailed = self.query_mode == 'detailed' or (self.query_mode == 'alternate' and number % 2)
                    query = DETAIL_QUERY if detailed else READ_QUERY
                    rows = reader.query(query)
                    outcomes['native_reads'] += 1
                    detail = json.loads(rows[0]) if detailed else None
                    consistent = detail['consistent'] if detail is not None else rows == ['t']
                    if not consistent:
                        outcomes['first_skew'] = dict(read=number, kind='detailed' if detailed else 'original',
                            rows=rows, detail=detail, completed_writer_transactions=len(committed))
                        break
                finally:
                    reader.query('COMMIT')
        finally:
            stop.set()
            try:
                if writer.ident is not None:
                    writer.join(timeout=20)
                    if writer.is_alive():
                        raise RuntimeError('native writer did not stop')
                # Reuse the same plans after the last commit. A plan frozen at
                # its original epoch could otherwise agree with itself forever.
                if self.modes and committed and not errors and sys.exc_info()[0] is None:
                    outcomes['final_rows'] = {kind: [reader.query(sql) for sql in pair]
                                              for kind, pair in statements.items()}
            finally:
                reader.close()
        self.evidence.update(writer_errors=errors, writer_commits=len(committed),
                             elapsed_seconds=time.monotonic()-started,
                             reader_invariant_passed=outcomes['first_skew'] is None)
        self.check('native writer completes concurrent committed transactions', bool(committed), True)
        self.check('native writer has no errors', errors, [])
        for kind, rows in outcomes.get('final_rows', {}).items():
            self.check(f'{kind} sees the final heap and mirror epoch', rows,
                       [[f'{committed[-1]}|{committed[-1]}']] * 2)
        self.equal()
        self.check('quiescent native aggregates agree', self.value(READ_QUERY), 't')
        if self.require_consistent:
            self.check('native statement reads remain consistent under concurrent commits',
                       outcomes['first_skew'] is None, True)
            for kind, counts in outcomes.get('by_query', {}).items():
                self.check(f'{kind} observes advancing epochs during the run',
                           counts['first_epoch'] is not None and counts['last_epoch'] > counts['first_epoch'], True)
        print('Snapshot diagnostic: ' + json.dumps(outcomes), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--isolation', choices=['read committed', 'repeatable read'], default='read committed')
    parser.add_argument('--iterations', type=int, default=500)
    parser.add_argument('--query', choices=['original', 'detailed', 'alternate', 'matrix', *MATRIX],
                        default='alternate', help='matrix rotates join and scalar subquery reads, plain and prepared')
    parser.add_argument('--statement-snapshot', action='store_true')
    parser.add_argument('--require-consistent', action='store_true')
    args = parser.parse_args()
    if not 20 <= args.iterations <= 2000:
        parser.error('diagnostic is bounded to 20..2000 read iterations')
    sys.exit(ReaderSnapshotProbe(args.isolation, args.iterations, args.query,
        args.statement_snapshot, args.require_consistent).run())
