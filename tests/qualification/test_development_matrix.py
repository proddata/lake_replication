"""Validate successful installed fixtures against local development archives."""

import hashlib
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest

from check_development_matrix import FIXTURE_IMAGES, check_matrix


class DevelopmentMatrixTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.archive = self.directory / 'install.tar.gz'
        self.revision = 'a' * 40 + '-dirty'
        marker = f'{self.revision}\n'.encode()
        self.installed = []
        with tarfile.open(self.archive, 'w:gz') as bundle:
            info = tarfile.TarInfo('install/SOURCE_REVISION')
            info.size = len(marker)
            bundle.addfile(info, io.BytesIO(marker))
            for path in ('bin/lake-replication-direct', 'lib/lake_replication.so'):
                data = path.encode()
                entry = tarfile.TarInfo('install/payload/' + path)
                entry.size = len(data)
                bundle.addfile(entry, io.BytesIO(data))
                self.installed.append(f'{hashlib.sha256(data).hexdigest()}  /usr/local/{path}')
        self.digest = hashlib.sha256(self.archive.read_bytes()).hexdigest()
        self.runtime_image = 'sha256:' + 'b' * 64

    def result(self, **changes):
        result = dict(project='probe-1', archive_sha256=self.digest, archive_source_revision=self.revision,
                      installed_archive_binary_sha256=self.installed,
                      status='passed', cleanup_returncode=0, installer_verified_profile='stock',
                      checks=[dict(name='published rows', passed=True, actual=[1], expected=[1])],
                      images={name: dict(id=self.runtime_image) for name in FIXTURE_IMAGES})
        result.update(changes)
        return result

    def save_result(self, result, name='results.json'):
        path = self.directory / name
        path.write_text(json.dumps(result))
        return path

    def test_reports_profiles_images_result_digests_and_assertion_count(self):
        pool_image = 'sha256:' + 'c' * 64
        stock = self.save_result(self.result(pool_image=pool_image), 'stock.json')
        unverified = self.result(project='probe-2', installer_verified_profile=None)
        del unverified['archive_source_revision']
        plain = self.save_result(unverified, 'plain.json')
        report = check_matrix(self.archive, [stock, plain])
        self.assertEqual(report['archive_sha256'], self.digest)
        self.assertEqual(report['archive_source_revision'], self.revision)
        self.assertEqual(report['checks'], 2)
        first, second = report['results']
        self.assertEqual(first['result_sha256'], hashlib.sha256(stock.read_bytes()).hexdigest())
        self.assertEqual(first['image_ids']['pool_image'], pool_image)
        self.assertEqual(first['image_ids']['PUSH_PG_LAKE_IMAGE'], self.runtime_image)
        self.assertEqual(first['installer_verified_profile'], 'stock')
        self.assertIsNone(second['installer_verified_profile'])

    def test_rejects_mismatched_archive_failed_fixture_and_invalid_evidence(self):
        cases = (
            (dict(archive_sha256='0' * 64), 'archive SHA-256'),
            (dict(archive_source_revision='0' * 40), 'archive source revision'),
            (dict(status='error'), 'fixture status'),
            (dict(installed_archive_binary_sha256=[]), 'incomplete installed binary hashes'),
            (dict(installed_archive_binary_sha256=self.installed[:1] * 2), 'installed binary hashes differ'),
            (dict(installed_archive_binary_sha256=['bad', 'bad']), 'invalid installed binary hash'),
            (dict(cleanup_returncode=1), 'fixture cleanup'),
            (dict(cleanup_returncode=False), 'fixture cleanup'),
            (dict(checks=[]), 'at least one assertion'),
            (dict(checks=[dict(name='rows', passed=True, expected=1)]), 'assertion 1 is incomplete'),
            (dict(checks=[dict(name='rows', passed=True, actual=2, expected=1)]), 'assertion 1 did not pass'),
            (dict(checks=[dict(name='rows', passed=False, actual=1, expected=1)]), 'assertion 1 did not pass'),
            (dict(images={}), 'image records are missing'),
            (dict(images={name: dict(id='image:latest') for name in FIXTURE_IMAGES}), 'exact image ID'),
            (dict(pool_image='pool:latest'), 'PgBouncer does not have an exact image ID'),
        )
        for change, message in cases:
            with self.subTest(change=change):
                entry = self.save_result(self.result(**change))
                with self.assertRaisesRegex(ValueError, rf'results\.json: .*{message}'):
                    check_matrix(self.archive, [entry])

    def test_rejects_duplicate_project_and_missing_profile(self):
        result = self.result()
        first = self.save_result(result, 'first.json')
        second = self.save_result(result, 'second.json')
        with self.assertRaisesRegex(ValueError, 'second.json: duplicate fixture project'):
            check_matrix(self.archive, [first, second])
        del result['installer_verified_profile']
        entry = self.save_result(result)
        with self.assertRaisesRegex(ValueError, 'installer verification profile is missing'):
            check_matrix(self.archive, [entry])


if __name__ == '__main__':
    unittest.main()
