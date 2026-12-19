#!/usr/bin/env python3
"""Explain a reconstructed locked metadata query in a disposable mirror."""
import argparse
import os
import json
from pathlib import Path
import sys

from plans import scans, joins

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / 'tests/local_iceberg'))
from wal_direct_profile import DirectProfile
from wal_direct import DirectProbe
from session import Session


class LoaderProbe(DirectProfile):
    def __init__(self, windows, compact_after=None):
        super().__init__(windows=windows)
        self.compact_after = compact_after
        self.evidence['compact_after'] = compact_after
        self.transactions = windows * self.batch
        self.evidence.update(scope=__doc__, methodology='Fixed mixed 32-transaction growth batches. '
                             'No readers or table autovacuum. Fresh backend per rolled-back query. '
                             'Reconstructed executor counts only. No timing or publication throughput claim.', samples=[])
        self.evidence['workload'].update(transactions=self.transactions, publish_interval_ms=60000)

    def sample(self, phase, selective):
        field = int(self.value("""SELECT field_id FROM lake_table.field_id_mappings
              WHERE table_name='iceberg_mirror.a'::regclass AND pg_attnum=1"""))
        query = Path(__file__).with_name('loader.sql').read_text()
        clause = 'AND s.field_id OPERATOR(pg_catalog.=) ANY($2)' if selective else ''
        query = query.replace('/*SELECTIVE*/', clause)
        types = 'oid,bigint[]' if selective else 'oid'
        params = "'iceberg_mirror.a'::regclass" + (f',ARRAY[{field}]::bigint[]' if selective else '')
        result = self.sql(f"""BEGIN;
            SET LOCAL statement_timeout='30s';
            SELECT lake_direct.lock_target('iceberg_mirror.a');
            PREPARE loader({types}) AS {query};
            EXPLAIN(ANALYZE, TIMING OFF, BUFFERS, FORMAT JSON) EXECUTE loader({params});
            ROLLBACK;""")
        record = json.loads(result.stdout)[0]
        root = record['Plan']
        relations = list(scans(root))
        self.check('both catalog relations scanned',
                   {'files', 'data_file_column_stats'} <= {r['relation'] for r in relations}, True)
        self.evidence['samples'].append(dict(phase=phase, selective=selective, field=field,
            plans=[dict(output_rows=root['Actual Rows'], hits=root['Shared Hit Blocks'],
                        reads=root['Shared Read Blocks'], scans=relations, joins=list(joins(root)), explain=record)]))
        print(phase, 'selective', selective, 'rows', root['Actual Rows'], flush=True)

    def exercise(self):
        if self.evidence.get('pg_lake_revision') != '8180647d4535fdb1ed223f92f301ba6094a8ec3e':
            raise RuntimeError('review native loader identity before use')
        if any(os.environ.get(key) != '1' for key in ('WAL_DIRECT_PRELOCK', 'WAL_DIRECT_SELECTIVE_STATS')):
            raise RuntimeError('pinned coordinated selective-statistics image required')
        self.bootstrap()
        session = Session(self.sql_args())
        try:
            for number in range(self.windows):
                for _ in range(self.batch):
                    session.query(self.transaction_sql(self.next_transaction))
                    self.next_transaction += 1
                self.command(DirectProbe.worker(self, LAKE_DIRECT_MAX_COMMITS=str(self.batch),
                                                LAKE_DIRECT_PUBLISH_INTERVAL_MS='60000'), timeout=180)
                if number + 1 == self.compact_after:
                    self.evidence['before_vacuum'] = self.files()['current_files']
                    for table in 'ab':
                        self.command(self.sql_args(), input=f'VACUUM iceberg_mirror.{table}', timeout=180)
                    self.evidence['after_vacuum'] = self.files()['current_files']
                    self.check('vacuum reduces file count', sum(r['files'] for r in self.evidence['after_vacuum'])
                               < sum(r['files'] for r in self.evidence['before_vacuum']), True)
                    self.equal()
                if number in (0, self.windows - 1):
                    self.evidence.setdefault('file_counts', []).append(self.files()['current_files'])
                    self.sample(number, number != 0)
                    self.sample(number, number == 0)
                    self.equal()
                    self.check('source transaction count intact', self.value('SELECT commits FROM lake_direct.stream'),
                               str(self.next_transaction))
                    self.check('feedback bounded by durable progress', self.value('''
                        SELECT confirmed_flush_lsn <= published_lsn
                        FROM lake_direct.stream JOIN pg_replication_slots USING(slot_name)'''), 't')
            DirectProbe.journal_empty(self)
        finally:
            session.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--windows', type=int, choices=range(2, 17), default=4)
    parser.add_argument('--compact-after', type=int, help='vacuum after this many growth batches')
    args = parser.parse_args()
    if args.compact_after is not None and not 1 < args.compact_after < args.windows:
        parser.error('compact after the first sample and before the final batch')
    sys.exit(LoaderProbe(args.windows, args.compact_after).run())
