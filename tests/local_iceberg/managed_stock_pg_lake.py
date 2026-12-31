#!/usr/bin/env python3
"""Bounded native direct and journaled lifecycle on stock pg_lake."""
import argparse
import json
from pathlib import Path
import sys
import tarfile
from tempfile import TemporaryDirectory

from managed_native import ManagedNative
from managed_schema_additive import AdditiveChecks
from managed_runtime import installed_library_hashes, verify_running_image

PG_LAKE_REVISION = '8180647d4535fdb1ed223f92f301ba6094a8ec3e'

# Replace the inherited init mount to start with an empty capture database.
STOCK_OVERRIDE = {
    'services': {
        'postgres': {
            'volumes': [{'type': 'tmpfs', 'target': '/docker-entrypoint-initdb.d'}],
            'healthcheck': {'test': ['CMD', 'pg_isready', '-h', '127.0.0.1', '-d', 'capture']},
        },
    },
}


class StockInstall:
    installer_profile = "stock"

    def configure_stock(self, override):
        if self.candidate_image:
            raise ValueError('unset LAKE_PILOT_RUNTIME_IMAGE_ID for the stock pg_lake fixture')
        self.compose.extend(['-f', str(override)])
        self.evidence['scope'] = __doc__
        self.evidence['compose_override'] = STOCK_OVERRIDE
        self.evidence['unqualified'] += ['concurrent cross-table reader consistency',
                                         'manifest cleanup and storage failure',
                                         'hosted PostgreSQL or release compatibility']

    def stock_provenance(self):
        runtime = self.evidence['images']['PUSH_PG_LAKE_IMAGE']
        self.runtime_id = runtime['id']
        self.evidence['runtime_image_labels'] = json.loads(self.command(
            ['docker', 'image', 'inspect', self.runtime_id, '--format', '{{json .Config.Labels}}']).stdout)
        self.check('runtime image labels the pinned upstream revision',
                   self.evidence['runtime_image_labels'].get('org.opencontainers.image.revision'),
                   PG_LAKE_REVISION)
        history = self.command(
            ['docker', 'history', '--no-trunc', '--format', '{{.CreatedBy}}', self.runtime_id]).stdout
        (self.output / 'runtime-image-history.txt').write_text(history)
        with tarfile.open(self.archive, 'r:gz') as bundle:
            revision, = [member for member in bundle.getmembers()
                         if member.isfile() and member.name.endswith('/SOURCE_REVISION')]
            with bundle.extractfile(revision) as source:
                self.evidence['archive_source_revision'] = source.read().decode().strip()

    def stock_libraries(self):
        revision, *changes = self.command(self.compose + ['exec', '-T', 'postgres', 'sh', '-ec', '''
            marker="$(pg_config --sharedir)/pg_lake/lake-replication-patchset.json"
            if test -e "$marker" || test -L "$marker"; then
                echo "stock fixture refuses the patched pg_lake runtime marker" >&2
                exit 1
            fi
            git -C /opt/pg_lake rev-parse HEAD
            git -C /opt/pg_lake status --porcelain --untracked-files=no --ignore-submodules=all
        ''']).stdout.splitlines()
        self.check('on-image pg_lake source is clean at the pinned revision',
                   (revision, changes), (PG_LAKE_REVISION, []))
        return installed_library_hashes(self)

    def install(self):
        verify_running_image(self, self.runtime_id)
        libraries = self.stock_libraries()
        self.check('capture database has no existing replication extension', self.value(
            "SELECT count(*) FROM pg_extension WHERE extname='lake_replication'"), '0')
        # The cached PoC image includes a source-built payload. Remove those
        # files only inside this disposable container before installing the archive.
        self.command(self.compose + ['exec', '-T', '-u', 'root', 'postgres', 'sh', '-ec', '''
            extension_dir="$(pg_config --sharedir)/extension"
            library_dir="$(pg_config --pkglibdir)"
            rm -f /usr/local/bin/lake-replication-* "$library_dir"/lake_replication.so \
                "$extension_dir"/lake_replication.control "$extension_dir"/lake_replication--*.control \
                "$extension_dir"/lake_replication--*.sql "$library_dir"/bitcode/lake_replication.index.bc
            rm -rf "$library_dir"/bitcode/lake_replication
        '''])
        self.check('no lake_replication extension files remain before archive install', self.value(
            "SELECT count(*) FROM pg_available_extensions WHERE name='lake_replication'"), '0')
        self.sql('CREATE EXTENSION pg_lake CASCADE; CREATE EXTENSION dblink')
        super().install(fresh_database=True)
        self.check('the archive install preserves the stock pg_lake libraries',
                   self.stock_libraries(), libraries)
        self.evidence['server'] = json.loads(self.value('''SELECT json_build_object(
            'postgres', version(),
            'extensions', (SELECT json_object_agg(extname, extversion) FROM pg_extension),
            'catalog', current_setting('pg_lake_iceberg.default_catalog'),
            'object_store_catalog', current_setting('pg_lake_iceberg.enable_object_store_catalog')
        )'''))
        self.check('pg_lake uses only the local PostgreSQL catalog',
                   (self.evidence['server']['catalog'], self.evidence['server']['object_store_catalog']),
                   ('postgres', 'off'))


class ManagedStockPgLake(StockInstall, ManagedNative):
    def __init__(self, override):
        super().__init__()
        self.configure_stock(override)

    def provenance(self):
        super().provenance()
        self.stock_provenance()

    def wait_feedback(self, subscription):
        # Put work in both publications while both workers are running.
        self.sql('''BEGIN;
            UPDATE native_source SET note='native while journaled is active' WHERE id=1;
            UPDATE a SET note='journaled while native is active' WHERE id=1;
            COMMIT''')
        self.native_equal()
        self.wait("SELECT note FROM iceberg_mirror.a WHERE id=1", 'journaled while native is active')
        self.equal()
        self.check('both modes publish to pg_lake Iceberg tables', self.value('''
            SELECT count(*) FROM pg_foreign_table t
            JOIN pg_foreign_server s ON s.oid = t.ftserver
            WHERE s.srvname = 'pg_lake_iceberg'
                AND t.ftrelid IN ('native_mirror.native_source'::regclass,
                                  'iceberg_mirror.a'::regclass, 'iceberg_mirror.b'::regclass)
        '''), '3')
        self.check('explicit journaled subscription selects the journaled mode', self.value('''
            SELECT c.publication_mode
            FROM lake_replication.worker_launch_config c
            JOIN lake_replication.subscriptions s USING (subscription_id)
            WHERE s.subscription_name='local_iceberg'
        '''), 'journaled')
        super().wait_feedback(subscription)


class StockAdditive(AdditiveChecks, ManagedStockPgLake):
    pass


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--additive', action='store_true', help='include automatic nullable column additions')
    fixture = StockAdditive if parser.parse_args().additive else ManagedStockPgLake
    with TemporaryDirectory(prefix='lake-stock-pg-lake-') as directory:
        override = Path(directory) / 'compose.json'
        override.write_text(json.dumps(STOCK_OVERRIDE))
        return fixture(override).run()


if __name__ == '__main__':
    sys.exit(main())
