#!/usr/bin/env python3
"""Private ordered projection comparison with the documented reader and maintenance."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import sys

from managed_grouped_benchmark import ManagedBaseline, ROOT
from managed_reader_soak import ManagedReaderSoak

OVERLAY = ROOT / 'experiments/wal_direct/managed_selective_stats'


class ProjectionReaderRun(ManagedReaderSoak):
    def __init__(self, selection, image_id, smoke, one_hour):
        super().__init__('ordered', smoke=smoke, statement_snapshot=True)
        if not smoke and not one_hour:
            self.transactions = 7200
            self.evidence['phase'] = '15-minute'
        self.selection = selection
        self.image_id = image_id
        self.evidence.update(scope=__doc__, selective_stats=selection)
        self.evidence['workload']['transactions'] = self.transactions

    def provenance(self):
        super().provenance()
        self.command(['git', '-C', str(ROOT), 'verify-commit', self.evidence['source_commit']])
        self.check('private runtime image identity', self.evidence['images']['PUSH_PG_LAKE_IMAGE']['id'], self.image_id)
        historical = ROOT / 'experiments/wal_direct/selective_stats/patch.py'
        for path in (historical, OVERLAY / 'runtime.py', OVERLAY / 'port.py', OVERLAY / 'Dockerfile.runtime'):
            self.evidence['files_sha256'][str(path.relative_to(ROOT))] = hashlib.sha256(path.read_bytes()).hexdigest()

    def setup(self, mirror=False, seed=False):
        # The original reader verifier checks the release library identity.
        # Here verify the release marker plus the private replacement identity.
        ManagedBaseline.setup(self, mirror, seed)
        share = self.command(self.compose + ['exec', '-T', 'postgres', 'pg_config', '--sharedir']).stdout.strip()

        def marker(name):
            return json.loads(self.command(self.compose + ['exec', '-T', 'postgres', 'cat',
                                                          f'{share}/pg_lake/{name}']).stdout)
        runtime = marker('lake-managed-selective-runtime.json')
        release = marker('lake-replication-patchset.json')
        self.evidence['selective_runtime'] = runtime
        self.evidence['reader_snapshot_runtime'] = release
        self.check('projection inherits the installed reader prerequisite', runtime['patchset'], release)
        self.check('reader prerequisite is the expected patchset v2', release['patchset'], 'lake-replication-local-catalog-v2')
        self.check('patched snapshot source is the input to projection',
                   runtime['sources']['pg_lake_table/src/fdw/snapshot.c']['before'],
                   '3593c77ffff95728aef79a384869c2e887e6ba2cdc9396069bc18ce24a6b734f')
        libraries = {Path(path).stem: digest for digest, path in
                     (entry.split() for entry in self.evidence['native_runtime_library_sha256'])}
        self.check('runtime marker identifies the installed libraries',
                   {name: libraries[name] for name in runtime['libraries']}, runtime['libraries'])
        self.check('projection replaces only the table library',
                   [name for name, digest in runtime['base_libraries'].items() if libraries[name] != digest],
                   ['pg_lake_table'])
        self.check('original table and Iceberg library match the release marker',
                   {name: runtime['base_libraries'][name] for name in release['libraries']}, release['libraries'])
        files = self.evidence['files_sha256']
        for name in ('runtime.py', 'port.py'):
            self.check(f'overlay input {name}', runtime['inputs'][name], files[str((OVERLAY / name).relative_to(ROOT))])
        self.check('overlay uses captured historical projection', runtime['inputs']['legacy.py'],
                   files['experiments/wal_direct/selective_stats/patch.py'])
        self.sql(f"ALTER ROLE native_worker IN DATABASE capture SET lake_direct.selective_stats='{self.selection}'")
        args = self.sql_args()
        args[args.index('-U') + 1] = 'native_worker'
        self.check('fresh authenticated publisher login receives selected projection',
                   self.command(args, input='SHOW lake_direct.selective_stats').stdout.strip(), self.selection)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--selection', choices=('off', 'on'), required=True)
    parser.add_argument('--image-id', required=True)
    duration = parser.add_mutually_exclusive_group()
    duration.add_argument('--smoke', action='store_true', help='run 320 source transactions for fixture preflight')
    duration.add_argument('--one-hour', action='store_true', help='run the original 28,800-transaction reader gate')
    args = parser.parse_args()
    if not re.fullmatch(r'sha256:[0-9a-f]{64}', args.image_id):
        parser.error('--image-id must be the exact private image ID')
    return ProjectionReaderRun(args.selection, args.image_id, args.smoke, args.one_hour).run()


if __name__ == '__main__':
    sys.exit(main())
