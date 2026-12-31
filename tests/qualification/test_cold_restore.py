"""Offline restore pairing checks use small, synthetic cold trees."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


CHECKER = Path(__file__).resolve().parents[2] / 'deploy/install/check-cold-restore.py'


class RestoreTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.database = root / 'db'
        self.objects = root / 'objects'
        self.objects.mkdir()
        (self.database / 'global').mkdir(parents=True)
        (self.database / 'pg_wal').mkdir()
        (self.database / 'PG_VERSION').write_text('18\n')
        (self.database / 'global/pg_control').write_bytes(b'control')
        (self.objects / 'private-name').write_bytes(b'private-content')

    def run_check(self, action, data='', code=0, archive='a' * 64):
        if isinstance(data, str):
            data = data.encode()
        result = subprocess.run([sys.executable, CHECKER, action, '--database', self.database,
                                '--objects', self.objects, '--archive-sha256', archive],
                                input=data, capture_output=True, timeout=5)
        self.assertEqual(result.returncode, code, result)
        self.assertNotIn(b'private-', result.stdout + result.stderr)
        if code == 3:
            self.assertFalse(result.stdout)
            self.assertEqual(json.loads(result.stderr)['status'], 'unknown')
        return result.stdout

    def test_copied_pair_and_independent_mismatches(self):
        manifest = self.run_check('capture')
        self.objects = shutil.copytree(self.objects, self.objects.with_name('other'))
        self.assertEqual(json.loads(self.run_check('verify', manifest)), {'status': 'matched'})
        self.assertEqual(json.loads(self.run_check('verify', manifest, 2, 'b' * 64))['components'],
                         ['archive_sha256'])
        (self.objects / 'private-name').write_bytes(b'private-changed')
        self.assertEqual(json.loads(self.run_check('verify', manifest, 2))['components'], ['objects'])
        (self.database / 'pg_wal/extra').write_bytes(b'wal')
        self.assertEqual(json.loads(self.run_check('verify', manifest, 2))['components'], ['database', 'objects'])

    def test_refuse_invalid_manifest(self):
        manifest = self.run_check('capture')
        for data in (b'{}', b'null', b'truncated', b'\xff', b' ' * 8192 + manifest,
                     b'[' * 4000 + b']' * 4000,
                     b'{"format":"lake-cold-restore-v1",' + manifest[1:],
                     manifest.replace(b'"files":', b'"files": 1, "files":', 1)):
            with self.subTest(data=data[:40]):
                self.run_check('verify', data, 3)

    def test_refuse_invalid_manifest_field_types(self):
        manifest = self.run_check('capture')
        for component, key, value in (
                (None, 'archive_sha256', int('1' * 64)),
                ('database', 'sha256', int('1' * 64)),
                ('database', 'files', True),
                ('objects', 'bytes', 1.0),
                ('objects', 'files', 0)):
            with self.subTest(component=component, key=key, value=value):
                broken = json.loads(manifest)
                tree = broken[component] if component else broken
                tree[key] = value
                self.run_check('verify', json.dumps(broken), 3)

    def test_refuse_links_running_primary_and_overlapping_roots(self):
        (self.database / 'postmaster.pid').write_text('1')
        self.run_check('capture', code=3)
        (self.database / 'postmaster.pid').unlink()
        (self.objects / 'link').symlink_to(self.database)
        self.run_check('capture', code=3)
        self.objects = self.database / 'global'
        self.run_check('capture', code=3)

    def test_refuse_special_pg_version_and_dangling_pid(self):
        version = self.database / 'PG_VERSION'
        version.unlink()
        os.mkfifo(version)
        self.run_check('capture', code=3)
        version.unlink()
        version.symlink_to(self.objects / 'private-name')
        self.run_check('capture', code=3)
        version.unlink()
        version.write_text('18\n')
        (self.database / 'postmaster.pid').symlink_to(self.database / 'missing')
        self.run_check('capture', code=3)
