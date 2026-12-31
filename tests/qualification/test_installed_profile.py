"""Exercise a tiny archive against disposable pg_config output and paired libraries."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
STOCK_MODULES = ('pg_lake', 'pg_extension_base', 'pg_lake_copy', 'pg_lake_engine',
                 'pg_lake_iceberg', 'pg_lake_table', 'pg_map')


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


class InstalledProfileTests(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        root = Path(scratch.name)
        self.bundle = root / 'bundle'
        self.runtime = root / 'pg installation'
        self.destination = root / 'stage'
        self.prereq = self.bundle / 'PG_LAKE_PREREQUISITE'
        shutil.copytree(ROOT / 'deploy/pg_lake', self.prereq,
                        ignore=shutil.ignore_patterns('__pycache__'))
        shutil.copyfile(ROOT / 'deploy/install/install.sh', self.bundle / 'install.sh')
        for name in ('pg_lake', 'pg_extension_base', 'dblink', 'btree_gist'):
            self.write(self.runtime / 'share/extension' / (name + '.control'))
        for name in ('bin/lake-replication-direct', 'lib/lake_replication.so',
                     'extension/lake_replication.control', 'extension/lake_replication--0.1.0-beta.5.sql'):
            self.write(self.bundle / 'payload' / name)
        self.write(self.bundle / 'TARGETARCH', 'arm64')
        self.write(self.bundle / 'VERSION', 'fixture')
        self.write(self.bundle / 'SOURCE_REVISION', 'a' * 40)
        self.write(root / 'uname', '#!/bin/sh\necho aarch64\n', True)
        pg_config = self.runtime / 'pg_config'
        self.write(pg_config, '''#!/bin/sh
case "$1" in
    --version) echo "PostgreSQL 18.6" ;;
    --sharedir) echo "${0%/*}/share" ;;
    --pkglibdir) echo "${0%/*}/lib" ;;
    *) exit 1 ;;
esac
''', True)
        self.env = dict(os.environ, PATH=str(root) + os.pathsep + os.environ['PATH'],
                        DESTDIR=str(self.destination), PG_CONFIG=str(pg_config))
        self.marker_path = self.runtime / 'share/pg_lake/lake-replication-patchset.json'
        self.libraries = {}
        for module in ('pg_lake_iceberg', 'pg_lake_table'):
            path = self.runtime / 'lib' / (module + '.so')
            self.write(path, module)
            self.libraries[module] = digest(path)
        self.set_profile('ordered-projection')

    @staticmethod
    def write(path, content='fixture', executable=False):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
        if executable:
            path.chmod(0o755)

    def set_profile(self, profile):
        path = self.prereq / ('patchset.json' if profile == 'default' else 'patchset-ordered-projection.json')
        manifest = json.loads(path.read_text())
        self.marker = dict(patchset=manifest['patchset'], upstream_revision=manifest['upstream_revisions'][0],
                           patch_sha256=manifest['patch_sha256'], manifest_sha256=digest(path), state='after',
                           postgres_version='PostgreSQL 18.6', libraries=self.libraries)
        self.write(self.marker_path, json.dumps(self.marker))

    def verify(self, profile='ordered-projection'):
        return subprocess.run([sys.executable, self.prereq / 'patchset.py', 'verify', '--profile', profile],
                              env=self.env, text=True, capture_output=True)

    def checksum_bundle(self):
        manifest = self.bundle / 'SHA256SUMS'
        checksums = ''.join(f'{digest(path)}  ./{path.relative_to(self.bundle)}\n'
                            for path in self.bundle.rglob('*') if path.is_file() and path != manifest)
        self.write(manifest, checksums)

    def install(self, *arguments):
        return subprocess.run(['sh', self.bundle / 'install.sh', *arguments],
                              env=self.env, text=True, capture_output=True)

    def set_stock_profile(self):
        self.marker_path.unlink()
        extension = self.runtime / 'share/extension'
        for module in STOCK_MODULES:
            self.write(extension / f'{module}.control', "  default_version = '3.6' # default\n")
            self.write(self.runtime / 'lib' / f'{module}.so')
            versions = {
                'pg_extension_base': ('1.6', '3.1'),
                'pg_map': ('1.2', '3.1'),
            }.get(module, ('3.0', '3.1')) + ('3.2', '3.3', '3.4', '3.5', '3.6')
            self.write(extension / f'{module}--{versions[0]}.sql')
            for old, new in zip(versions, versions[1:]):
                self.write(extension / f'{module}--{old}--{new}.sql')
        return extension

    def test_each_profile_and_mismatch(self):
        for profile in ('default', 'ordered-projection'):
            self.set_profile(profile)
            result = self.verify(profile)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads(result.stdout), self.marker)
            other = 'default' if profile != 'default' else 'ordered-projection'
            self.assertNotEqual(self.verify(other).returncode, 0)

    def test_rejects_stale_or_incomplete_marker(self):
        for key in self.marker:
            with self.subTest(key=key):
                self.write(self.marker_path, json.dumps(dict(self.marker, **{key: 'stale'})))
                self.assertNotEqual(self.verify().returncode, 0)
        for content in ('[]', '{}', 'invalid'):
            self.write(self.marker_path, content)
            self.assertNotEqual(self.verify().returncode, 0)
        self.marker_path.unlink()
        self.assertNotEqual(self.verify().returncode, 0)

    def test_rejects_either_replaced_library(self):
        for name in self.libraries:
            path = self.runtime / 'lib' / (name + '.so')
            self.write(path, 'replacement')
            self.assertIn('mismatch: libraries', self.verify().stderr)
            self.write(path, name)

    @unittest.skipUnless(shutil.which('sha256sum'), 'installer requires sha256sum')
    def test_fresh_install_checks_prerequisites_and_existing_scripts_before_copy(self):
        self.checksum_bundle()
        gist = self.runtime / 'share/extension/btree_gist.control'
        gist.unlink()
        self.assertIn('btree_gist extension is required', self.install().stderr)
        self.assertFalse(self.destination.exists())
        self.write(gist)

        extension = self.destination / self.runtime.relative_to('/') / 'share/extension'
        worker = self.destination / 'usr/local/bin/lake-replication-direct'
        self.write(worker, 'existing')
        for name in ('lake_replication--0.1.0-beta.4.sql',
                     'lake_replication--0.1.0-beta.4--0.1.0-beta.5.sql',
                     'lake_replication--0.1.0-beta.5.control'):
            with self.subTest(name=name):
                self.write(extension / name, 'old')
                result = self.install()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('Conflicting file: ' + str(extension / name), result.stderr)
                self.assertEqual((extension / name).read_text(), 'old')
                self.assertEqual(worker.read_text(), 'existing')
                (extension / name).unlink()

        self.write(extension / 'lake_replication_capture--1.sql', 'separate')
        for _ in range(2):
            result = self.install()
            self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual((extension / 'lake_replication_capture--1.sql').read_text(), 'separate')

    @unittest.skipUnless(shutil.which('sha256sum'), 'installer requires sha256sum')
    def test_installer_checks_profile_before_copy(self):
        self.checksum_bundle()
        self.assertIn('marker mismatch', self.install('--verify-profile', 'default').stderr)
        self.assertFalse(self.destination.exists())
        result = self.install('--verify-profile', 'ordered-projection')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue((self.destination / 'usr/local/bin/lake-replication-direct').is_file())

    @unittest.skipUnless(shutil.which('sha256sum'), 'installer requires sha256sum')
    def test_installer_accepts_stock_prerequisites_with_upstream_or_direct_sql(self):
        extension = self.set_stock_profile()
        self.checksum_bundle()
        self.assertNotEqual(self.install('--verify-profile', 'default').returncode, 0)
        self.assertFalse(self.destination.exists())

        for direct_sql in (False, True):
            with self.subTest(direct_sql=direct_sql):
                if direct_sql:
                    for module in STOCK_MODULES:
                        for script in extension.glob(f'{module}--*.sql'):
                            script.unlink()
                        self.write(extension / f'{module}--3.6.sql')
                result = self.install('--verify-profile', 'stock')
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn('Checked stock pg_lake 3.6 development prerequisites.', result.stdout)
                self.assertIn('Source revision and library provenance are unverified.', result.stdout)
                self.assertTrue((self.destination / 'usr/local/bin/lake-replication-direct').is_file())
                shutil.rmtree(self.destination)

    @unittest.skipUnless(shutil.which('sha256sum'), 'installer requires sha256sum')
    def test_installer_rejects_stock_with_patchset_marker(self):
        self.set_stock_profile()
        self.checksum_bundle()

        self.set_profile('ordered-projection')
        result = self.install('--verify-profile', 'stock')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('stock pg_lake rejects the patchset marker', result.stderr)
        self.marker_path.unlink()

        self.marker_path.symlink_to('absent.json')
        result = self.install('--verify-profile', 'stock')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('stock pg_lake rejects the patchset marker', result.stderr)
        self.assertFalse(self.destination.exists())

    @unittest.skipUnless(shutil.which('sha256sum'), 'installer requires sha256sum')
    def test_installer_rejects_incomplete_stock_prerequisites(self):
        extension = self.set_stock_profile()
        self.checksum_bundle()

        for path in (extension / 'pg_lake_iceberg.control',
                     self.runtime / 'lib/pg_lake_table.so',
                     extension / 'pg_extension_base--1.6.sql',
                     extension / 'pg_map--3.2--3.3.sql',
                     extension / 'pg_lake--3.5--3.6.sql'):
            with self.subTest(path=path):
                original = path.read_text()
                path.unlink()
                result = self.install('--verify-profile', 'stock')
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(str(path), result.stderr)
                self.assertFalse(self.destination.exists())
                self.write(path, original)

        self.write(self.runtime / 'lib/pg_lake_engine.so', '')
        result = self.install('--verify-profile', 'stock')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('pg_lake_engine.so', result.stderr)
        self.assertFalse(self.destination.exists())

    @unittest.skipUnless(shutil.which('sha256sum'), 'installer requires sha256sum')
    def test_installer_rejects_wrong_or_ambiguous_stock_version(self):
        extension = self.set_stock_profile()
        self.checksum_bundle()
        control = extension / 'pg_lake_table.control'
        for content in ("default_version = '3.7'\n", "# default_version = '3.6'\n",
                        "default_version = '3.6'\ndefault_version = '3.7'\n"):
            with self.subTest(content=content):
                self.write(control, content)
                result = self.install('--verify-profile', 'stock')
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('requires default_version 3.6 in ' + str(control), result.stderr)
                self.assertFalse(self.destination.exists())

    @unittest.skipUnless(shutil.which('sha256sum'), 'installer requires sha256sum')
    def test_development_update_requires_manifest_and_explicit_opt_in(self):
        update_name = 'lake_replication--0.1.0-beta.4--0.1.0-beta.5.sql'
        update = self.bundle / 'DEVELOPMENT_UPDATES' / update_name
        installed_extension = self.destination / self.runtime.relative_to('/') / 'share/extension'
        enable = '--enable-development-upgrade'

        # Unlisted SQL outside the dedicated development payload cannot be installed.
        self.write(self.bundle / 'payload/extension' / update_name)
        self.checksum_bundle()
        self.assertIn('requires the verified development upgrade archive', self.install(enable).stderr)
        self.assertFalse(self.destination.exists())
        result = self.install()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse((installed_extension / update_name).exists())
        shutil.rmtree(self.destination)

        self.write(update)
        self.assertIn('requires the verified development upgrade archive', self.install(enable).stderr)
        self.checksum_bundle()
        self.assertIn('development upgrade archive requires', self.install().stderr)
        self.write(update, 'tampered SQL')
        self.assertIn('checksum verification failed', self.install(enable).stderr)
        self.assertFalse(self.destination.exists())

        self.write(update)
        result = self.install(enable, '--verify-profile', 'ordered-projection')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(set(path.name for path in installed_extension.glob('*.sql')),
                         {update_name, 'lake_replication--0.1.0-beta.5.sql'})
        self.assertEqual((installed_extension / update_name).read_bytes(), update.read_bytes())
        result = subprocess.run(['sh', ROOT / 'deploy/install/uninstall.sh'],
                                env=self.env, text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(list(installed_extension.iterdir()), [])
