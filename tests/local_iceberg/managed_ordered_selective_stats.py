#!/usr/bin/env python3
"""Compare managed ordered replay with bigint-id statistics projection off/on."""
import argparse
import hashlib
from pathlib import Path
import re
import sys

from managed_ordered_replay import OrderedReplay, ROOT
from session import Session


class SelectiveReplay(OrderedReplay):
    def __init__(self, args):
        super().__init__('idle', args.aged_batches, not args.counters_off, args.image_id)
        self.selection = args.selection
        self.evidence.update(scope=__doc__, selective_stats=args.selection)

    def provenance(self):
        super().provenance()
        directory = ROOT / 'experiments/wal_direct/managed_selective_stats'
        inputs = [path for path in sorted(directory.iterdir()) if path.is_file()]
        inputs.append(ROOT / 'experiments/wal_direct/selective_stats/patch.py')
        for path in inputs:
            self.evidence['files_sha256'][str(path.relative_to(ROOT))] = hashlib.sha256(path.read_bytes()).hexdigest()

    def install_profile(self):
        super().install_profile()
        marker = self.evidence['stage_runtime']['managed_selective_stats']
        adapter = 'experiments/wal_direct/managed_selective_stats/port.py'
        self.check('installed projection adapter matches captured source', marker['adapter_sha256'],
                   self.evidence['files_sha256'][adapter])
        self.check('installed projection matches captured historical transformation', marker['legacy_source'],
                   self.evidence['files_sha256']['experiments/wal_direct/selective_stats/patch.py'])
        scope = f'lake_direct_{self.subscription}'
        definition = self.value(f"SELECT pg_get_functiondef('{scope}.publish(pg_lsn,pg_lsn,pg_lsn,jsonb,bigint)'::regprocedure)")
        anchor = f'PERFORM {scope}.replay_profile('
        if definition.count(anchor) != 1:
            raise RuntimeError('missing measured publication profile hook')
        setting = f"PERFORM set_config('lake_direct.selective_stats', '{self.selection}', true);\n"
        self.sql(definition.replace(anchor, setting + anchor))

    def verify_projection(self):
        # Run after the measured replay and after stopping its publisher. Keep
        # these witnesses on a scratch table outside publication's mapping.
        self.set_subscription(False)
        self.sql('''CREATE TABLE iceberg_mirror.projection_check(id bigint, note text) USING iceberg;
                    CREATE TABLE projection_expected(id bigint, note text)''')
        for key in range(1, 9):
            self.sql(f"INSERT INTO iceberg_mirror.projection_check VALUES ({key},'value{key}');"
                     f"INSERT INTO projection_expected VALUES ({key},'value{key}')")
        target = 'iceberg_mirror.projection_check'
        relation = self.value(f"SELECT '{target}'::regclass::oid")
        far = self.value(f'SELECT max(id) FROM lake_table.files WHERE table_name={relation}::oid')
        holder = Session(self.sql_args())
        try:
            pid = holder.query('SELECT pg_backend_pid()')[0]
            holder.query("SET lake_direct.stats_trace='on';SET lake_direct.selective_stats='off'")
            holder.query(f"BEGIN;UPDATE {target} SET note='control' WHERE id=1;ROLLBACK")
            holder.query("SET lake_direct.selective_stats='on'")
            holder.query(f"BEGIN;UPDATE {target} SET note='candidate' WHERE id=1")
            self.check('mutation keeps the class-101 target lock', self.value(f'''SELECT EXISTS (
                SELECT FROM pg_locks WHERE locktype='advisory' AND pid={pid} AND classid=0
                  AND objid={relation} AND objsubid=101 AND granted)'''), 't')
            blocked = self.sql(f'SELECT id FROM lake_table.files WHERE id={far} FOR UPDATE NOWAIT', required=False)
            self.check('unrelated file row lock is retained', blocked.returncode != 0 and '55P03' in blocked.stderr, True)
            holder.query('ROLLBACK')
            self.check('rollback releases the original file row lock',
                       self.value(f'SELECT id FROM lake_table.files WHERE id={far} FOR UPDATE NOWAIT'), far)
            holder.query(f"BEGIN;UPDATE {target} SET note='fallback' WHERE note='value1';ROLLBACK")
            holder.query(f"BEGIN;DELETE FROM {target} WHERE true;ROLLBACK")
            holder.query(f"BEGIN;UPDATE {target} SET note='two columns' WHERE id=1 AND note='value1';ROLLBACK")
            holder.query("SET lake_direct.stats_trace='off'")
            holder.query(f'''BEGIN;
                INSERT INTO {target} VALUES (9,'new');
                UPDATE {target} SET id=10 WHERE id=9;
                UPDATE {target} SET note='own write' WHERE id=10;
                DELETE FROM {target} WHERE id=10;
                UPDATE {target} SET note='changed' WHERE id=2;
                UPDATE projection_expected SET note='changed' WHERE id=2;
                COMMIT''')
            self.sql(f'''DELETE FROM lake_table.data_file_column_stats WHERE table_name={relation}::oid
                AND field_id=(SELECT field_id FROM lake_table.field_id_mappings
                WHERE table_name={relation}::oid AND pg_attnum=1 AND parent_field_id IS NULL)''')
            holder.query(f'''BEGIN;
                UPDATE {target} SET note='missing stats' WHERE id=3;
                UPDATE projection_expected SET note='missing stats' WHERE id=3;
                COMMIT''')
            self.check('ordered own writes and missing stats preserve exact rows', self.value(f'''SELECT NOT EXISTS (
                (TABLE {target} EXCEPT ALL TABLE projection_expected) UNION ALL
                (TABLE projection_expected EXCEPT ALL TABLE {target}))'''), 't')
        finally:
            holder.close()
        logs = self.command(self.compose + ['logs', '--no-color', 'postgres']).stdout
        pattern = re.compile(rf'lake_selective_stats relation={relation} selected_fields=(\d+) rows=(\d+) for_update=1')
        traces = [tuple(map(int, match.groups())) for line in logs.splitlines() if f'[{pid}]' in line
                  if (match := pattern.search(line))]
        self.evidence['projection_traces'] = traces
        self.check('only the bigint key scan projects its statistics',
                   [fields for fields, _ in traces], [0, 1, 0, 0, 0])
        full, selected, text, constant, two_columns = [rows for _, rows in traces]
        self.check('projection reduces SPI rows and fallbacks retain them', selected < full == text == constant == two_columns, True)

    def exercise(self):
        super().exercise()
        if self.counters:
            profile = self.evidence['measurement']['profile']
            catalog = next(stage for stage in profile['stages'] if stage['name'] == 'catalog_load')
            self.check('ordered replay retains all 128 locking catalog loads', catalog['calls'], 128)
        self.verify_projection()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--selection', choices=('off', 'on'), required=True)
    parser.add_argument('--aged-batches', type=int, default=8)
    parser.add_argument('--image-id', required=True)
    parser.add_argument('--counters-off', action='store_true')
    args = parser.parse_args()
    if not 1 <= args.aged_batches <= 900 or not re.fullmatch(r'sha256:[0-9a-f]{64}', args.image_id):
        parser.error('use 1–900 age batches and an exact sha256 image ID')
    return SelectiveReplay(args).run()


if __name__ == '__main__':
    sys.exit(main())
