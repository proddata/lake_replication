#!/usr/bin/env python3
"""Explain the exact dynamic count guards separately from timed folding."""
import argparse
import json
import sys

from range_check import RangeCheck
from bounded import bounded_sql
from wal_check import HERE
from check import mixed_batch
from wal_direct import enable_prelock


def instrument(sql):
    # Retain the real validation. Explain its query once more with identical
    # format arguments and USING parameters, recording one JSON plan per target.
    start = sql.index('        EXECUTE format($guard$')
    end = sql.index('        IF mismatch THEN', start)
    guard = sql[start:end].replace('SELECT EXISTS (',
        'EXPLAIN (VERBOSE, ANALYZE, FORMAT JSON) SELECT EXISTS (').replace('INTO mismatch', 'INTO plan')
    return (sql[:end] + guard + '        INSERT INTO pg_temp.plans VALUES(target.rel,plan);\n' +
            sql[end:]).replace('    mismatch boolean;', '    mismatch boolean;\n    plan json;')


def scans(node):
    if 'Data Files Scanned' in node:
        yield int(node['Data Files Scanned'])
    for child in node.get('Plans', []):
        yield from scans(child)


class ScanCheck(RangeCheck):
    def diagnostic(self, label):
        if label not in ('control0','bounded1'):
            return
        source = (HERE / 'fold.sql').read_bytes()
        sql = bounded_sql(source) if label == 'bounded1' else source.decode().replace(
            'CREATE FUNCTION','CREATE OR REPLACE FUNCTION',1)
        oids = {i: int(self.value(f"SELECT '{t}'::regclass::oid")) for i,t in enumerate('ab',1)}
        rows = [dict(c, remote_relation_id=oids[c['remote_relation_id']])
                for tx in mixed_batch()['transactions'] for c in tx['changes']]
        output = self.value(f"""BEGIN; CREATE TEMP TABLE plans(rel bigint,plan json);
            {instrument(sql)}
            SELECT lake_direct.apply_payload('[]');
            SELECT jsonb_array_length(lake_direct.fold_changes('{json.dumps(rows)}',true));
            SELECT jsonb_agg(plan ORDER BY rel) FROM plans;
            ROLLBACK;""")
        plans = json.loads(output.splitlines()[-1])
        (self.output / (label+'.json')).write_text(json.dumps(plans,indent=2))
        counts = [list(scans(plan[0]['Plan'])) for plan in plans]
        self.evidence[label+'_files_scanned'] = counts
        self.check(label+' two mirror scans', list(map(len,counts)), [1,1])

    def exercise(self):
        self.evidence['scope'] = __doc__
        self.bootstrap()
        self.equal()
        self.sql("SELECT pg_drop_replication_slot('wal_direct_slot')")


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('layouts', nargs='+', choices=['disjoint','overlapping'])
    sys.exit(max(ScanCheck(layout).run() for layout in parser.parse_args().layouts))
