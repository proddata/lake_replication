#!/usr/bin/env python3
"""Paired validation costs with the same million extra keys in two file layouts."""
import argparse
import hashlib
import json
import sys

from aged import Aged
from bounded import bounded_sql
from wal_check import HERE, workload
from wal_direct import enable_prelock


class RangeCheck(Aged):
    def __init__(self, layout):
        super().__init__('grouped', False)
        self.layout = layout
        self.evidence.update(scope=__doc__, layout=layout, paced=False)

    def before_slot(self):
        enable_prelock(self)
        self.check('coordinated runtime', self.evidence.get('statement_snapshot'), True)
        for t in 'ab':
            self.sql(f"ALTER FOREIGN TABLE iceberg_mirror.{t} OPTIONS(ADD autovacuum_enabled 'false')")
            # Sorted by sequence i, each INSERT creates one file. The mixed
            # layout puts unrelated keys on both sides of the range in every file.
            key = ('CASE WHEN i<=500000 THEN -i ELSE i-500000+1000 END'
                   if self.layout == 'disjoint' else
                   'CASE WHEN i%2=0 THEN -(i/2) ELSE (i+1)/2+1000 END')
            self.sql(f"INSERT INTO {t} SELECT {key},'extra' FROM generate_series(1,1000000) i")
            self.sql('\n'.join(f"INSERT INTO iceberg_mirror.{t} SELECT {key},'extra' "
                               f"FROM generate_series({n+1},{n+10000}) i;"
                               for n in range(0,1000000,10000)))
        self.check('same starting files', self.files(), 202)
        original = (HERE / 'fold.sql').read_bytes()
        bounded = bounded_sql(original)
        self.evidence['bounded_sha256'] = hashlib.sha256(bounded.encode()).hexdigest()
        for i, filtered in enumerate((False, True, True, False)):
            self.sql(bounded if filtered else original.decode().replace('CREATE FUNCTION',
                                                                      'CREATE OR REPLACE FUNCTION', 1))
            self.diagnostic(('bounded' if filtered else 'control') + str(i))
        self.sql(bounded)
        # Independent rollback tests against the same matching positive keys.
        for name, mutation in [('duplicate', "INSERT INTO iceberg_mirror.a VALUES(1,'dup')"),
                               ('missing', 'DELETE FROM iceberg_mirror.a WHERE id=1'),
                               ('canceled', "INSERT INTO iceberg_mirror.a VALUES(6,'collision')")]:
            if name == 'canceled':
                changes = '''[{"operation":"insert","new_tuple":{"id":"6","note":null}},
                              {"operation":"delete","old_tuple":{"id":"6"}}]'''
            else:
                changes = '''[{"operation":"delete","old_tuple":{"id":"1"}}]'''
            result = self.sql(f"""BEGIN; {mutation}; SELECT lake_direct.apply_payload('[]');
                SELECT lake_direct.fold_changes(jsonb_agg(c || jsonb_build_object(
                    'remote_relation_id','a'::regclass::oid::bigint,'relation_schema_version',1)),true)
                FROM jsonb_array_elements('{changes}') c; ROLLBACK;""", required=False)
            self.check(name + ' rejected', result.returncode != 0 and
                       'initial state mismatch' in result.stderr, True)

    def exercise(self):
        self.evidence['direct_binary_sha256'] = self.command(
            self.compose + ['exec','-T','postgres','sha256sum','/usr/local/bin/lake-replication-direct']
        ).stdout.split()[0]
        self.bootstrap()
        self.equal()
        self.sql('\n'.join(workload()))
        self.run_group(32)
        self.check('one grouped WAL publication', self.counts(), (32,1))
        self.check('feedback caught up', self.feedback(), self.state())
        self.sql((HERE / 'retry.sql').read_text())
        self.equal()
        self.check_recovery()
        self.sql("SELECT pg_drop_replication_slot('wal_direct_slot')")


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('layouts', nargs='+', choices=['disjoint','overlapping'])
    sys.exit(max(RangeCheck(layout).run() for layout in parser.parse_args().layouts))
