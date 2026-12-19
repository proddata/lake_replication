#!/usr/bin/env python3
"""Compare original and reduced DML on private native mirrors without source feedback."""
import json
from pathlib import Path
import sys

from net_changes import plan

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / 'tests/local_iceberg'))
from wal_direct import DirectProbe, ROOT


def mixed_batch():
    transactions = []
    for i in range(32):
        low = 5 + i * 4
        rows = []
        for relation in (1, 2):
            for key in range(low, low + 4):
                rows.append(dict(remote_relation_id=relation, relation_schema_version=1, operation='insert',
                                 new_tuple=dict(id=str(key), note='x' * 256)))
        for relation in (1, 2):
            rows.append(dict(remote_relation_id=relation, relation_schema_version=1, operation='update',
                             old_tuple=dict(id=str(low - 4)), new_tuple=dict(id=str(low - 4), note='u' * 256)))
            rows.append(dict(remote_relation_id=relation, relation_schema_version=1, operation='delete',
                             old_tuple=dict(id=str(low - 3))))
        transactions.append(dict(commit=2*i + 1, end=2*i + 2, changes=rows))
    return dict(previous=0, transactions=transactions)


class NativeComparison(DirectProbe):
    def exercise(self):
        self.sql((ROOT / 'experiments/wal_direct/install.sql').read_text())
        source = mixed_batch()
        output = plan(json.dumps(source).encode())
        self.evidence.update(scope=__doc__, source_sha256=output['source_sha256'], arms={},
                             unqualified=['CDC', 'crash recovery', 'concurrent writers', 'performance'])
        for table in 'ab':
            self.sql(f"CREATE TABLE {table}(id bigint PRIMARY KEY, note text); "
                     f"INSERT INTO {table} SELECT i,'seed' FROM generate_series(1,4) i")
        oids = {i: int(self.value(f"SELECT '{table}'::regclass::oid"))
                for i, table in enumerate('ab', 1)}
        for arm, batch in [('ordered', source), ('reduced', output['atomic_batch']),
                           ('grouped', output['atomic_batch'])]:
            self.sql(f'CREATE SCHEMA {arm}; DELETE FROM lake_direct.mapping')
            for table in 'ab':
                target = f'{arm}.{table}'
                self.sql(f"""CREATE TABLE {target}(id bigint NOT NULL, note text) USING iceberg;
                    INSERT INTO {target} SELECT * FROM {table};
                    INSERT INTO lake_direct.mapping SELECT '{table}'::regclass,'{target}'::regclass,
                        lake_direct.descriptor('{table}'),lake_direct.shape('{table}'),lake_direct.shape('{target}')""")
            # Fixed private names, trusted fixture JSON, no slot or WAL acknowledgement.
            rows = [dict(row, remote_relation_id=oids[row['remote_relation_id']])
                    for tx in batch['transactions'] for row in tx['changes']]
            if arm == 'grouped':
                # Only these two independent, trigger-free mirrors. Each final
                # key is unique and there are no cross-key constraints.
                keys = {(r['remote_relation_id'], (r.get('old_tuple') or r['new_tuple'])['id'])
                        for r in rows}
                self.check('one surviving operation per key', len(keys), len(rows))
                rows.sort(key=lambda r: (r['remote_relation_id'], r['operation']))
            guards = json.dumps(output['required_initial_counts']).replace("'", "''")
            payload = json.dumps(rows).replace("'", "''")
            prefix = f"""BEGIN;
                DO $$ BEGIN
                IF EXISTS (
                    WITH counts AS (SELECT 1 AS relation,id,count(*) AS n FROM {arm}.a GROUP BY id
                              UNION ALL SELECT 2,id,count(*) FROM {arm}.b GROUP BY id)
                    SELECT FROM jsonb_to_recordset('{guards}'::jsonb) AS g(relation int,id bigint,initial_count int)
                    LEFT JOIN counts USING(relation,id) WHERE coalesce(n,0) <> g.initial_count
                ) THEN RAISE EXCEPTION 'initial state mismatch'; END IF;
                END $$;
                SELECT lake_direct.apply_payload('{payload}'::jsonb);"""
            self.sql(prefix + 'ROLLBACK;')
            self.compare(arm, 'public', 'rollback')
            self.sql(prefix + 'COMMIT;')
            rejected = self.sql(prefix + 'COMMIT;', required=False)
            self.check('reject changed initial state ' + arm, 'initial state mismatch' in rejected.stderr, True)
            self.evidence['arms'][arm] = dict(changes=len(rows), files=int(self.value(
                f"SELECT count(*) FROM lake_table.files WHERE table_name IN ('{arm}.a'::regclass,'{arm}.b'::regclass)")))
        self.compare('ordered', 'reduced', 'committed')
        self.compare('ordered', 'grouped', 'grouped')
        for table in 'ab':
            self.check('expected cardinality ' + table, self.value(f'SELECT count(*) FROM reduced.{table}'), '100')
        self.check('no synthetic progress', self.value('SELECT count(*) FROM lake_direct.stream'), '0')

    def compare(self, left, right, phase):
        for table in 'ab':
            self.check(f'{phase} {left} {table}', self.value(f'''SELECT NOT EXISTS(
                (TABLE {left}.{table} EXCEPT ALL TABLE {right}.{table}) UNION ALL
                (TABLE {right}.{table} EXCEPT ALL TABLE {left}.{table}))'''), 't')


if __name__ == '__main__':
    sys.exit(NativeComparison().run())
