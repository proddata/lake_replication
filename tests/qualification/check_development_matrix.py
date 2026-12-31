#!/usr/bin/env python3
"""Check installed development results against one local archive."""

import argparse
import hashlib
import json
from pathlib import Path
import re
import tarfile


IMAGE_ID = re.compile(r'sha256:[0-9a-f]{64}')
FIXTURE_IMAGES = ('PUSH_PG_LAKE_IMAGE', 'PUSH_STORAGE_IMAGE', 'PUSH_STORAGE_INIT_IMAGE')


def archive_identity(archive):
    with archive.open('rb') as stream:
        digest = hashlib.file_digest(stream, 'sha256').hexdigest()
        stream.seek(0)
        with tarfile.open(fileobj=stream, mode='r:gz') as bundle:
            markers = [entry for entry in bundle if Path(entry.name).name == 'SOURCE_REVISION']
            if len(markers) != 1 or not markers[0].isfile() or not 1 <= markers[0].size <= 128:
                raise ValueError(f'{archive}: expected one regular SOURCE_REVISION marker')
            with bundle.extractfile(markers[0]) as source:
                revision = source.read().decode().strip()
            payload = Path(markers[0].name).parent / 'payload'
            binaries = {}
            for entry in bundle.getmembers():
                path = Path(entry.name)
                if path.parent not in (payload / 'bin', payload / 'lib'):
                    continue
                if not entry.isfile() or path.name in binaries:
                    raise ValueError(f'{archive}: invalid or duplicate payload binary {entry.name}')
                with bundle.extractfile(entry) as binary:
                    binaries[path.name] = hashlib.file_digest(binary, 'sha256').hexdigest()
            if not {'lake_replication.so', 'lake-replication-direct'} <= binaries.keys():
                raise ValueError(f'{archive}: missing extension or direct worker')
    if not revision:
        raise ValueError(f'{archive}: SOURCE_REVISION is empty')
    return digest, revision, binaries


def validate_result(result, *, archive_digest, archive_revision, binaries):
    if not isinstance(result, dict):
        raise ValueError('expected a result object')
    if result.get('archive_sha256') != archive_digest:
        raise ValueError('archive SHA-256 differs from the local archive')
    if 'archive_source_revision' in result and result['archive_source_revision'] != archive_revision:
        raise ValueError('archive source revision differs from the local archive')
    if result.get('status') != 'passed':
        raise ValueError('fixture status is not passed')
    records = result.get('installed_archive_binary_sha256')
    if not isinstance(records, list) or len(records) != len(binaries):
        raise ValueError('incomplete installed binary hashes')
    installed = {}
    for record in records:
        if not isinstance(record, str) or '  ' not in record:
            raise ValueError('invalid installed binary hash')
        digest, path = record.split('  ', 1)
        installed[Path(path).name] = digest
    if installed != binaries:
        raise ValueError('installed binary hashes differ from archive payload')
    cleanup = result.get('cleanup_returncode')
    if type(cleanup) is not int or cleanup != 0:
        raise ValueError('fixture cleanup did not report exit code 0')
    project = result.get('project')
    if not isinstance(project, str) or not project.strip():
        raise ValueError('fixture project is missing')

    checks = result.get('checks')
    if not isinstance(checks, list) or not checks:
        raise ValueError('expected at least one assertion')
    for index, check in enumerate(checks, start=1):
        if (not isinstance(check, dict) or not isinstance(check.get('name'), str)
                or not check['name'].strip() or not {'actual', 'expected'} <= check.keys()):
            raise ValueError(f'assertion {index} is incomplete')
        if check.get('passed') is not True or check['actual'] != check['expected']:
            raise ValueError(f'assertion {index} did not pass: {check["name"]}')

    if ('installer_verified_profile' not in result
            or result['installer_verified_profile'] not in (None, 'default', 'stock', 'ordered-projection')):
        raise ValueError('installer verification profile is missing or invalid')
    images = result.get('images')
    if not isinstance(images, dict) or not set(FIXTURE_IMAGES) <= images.keys():
        raise ValueError('fixture image records are missing')
    image_ids = {}
    for name, image in images.items():
        image_id = image.get('id') if isinstance(image, dict) else None
        if not isinstance(image_id, str) or not IMAGE_ID.fullmatch(image_id):
            raise ValueError(f'{name} does not have an exact image ID')
        image_ids[name] = image_id
    if 'pool_image' in result:
        pool_image = result['pool_image']
        if not isinstance(pool_image, str) or not IMAGE_ID.fullmatch(pool_image):
            raise ValueError('PgBouncer does not have an exact image ID')
        image_ids['pool_image'] = pool_image

    return dict(project=project, checks=len(checks), image_ids=image_ids,
                installer_verified_profile=result['installer_verified_profile'])


def check_matrix(archive, results):
    archive_digest, revision, binaries = archive_identity(archive)
    reports = []
    projects = set()
    for path in results:
        try:
            raw = path.read_bytes()
            report = validate_result(json.loads(raw), archive_digest=archive_digest,
                                     archive_revision=revision, binaries=binaries)
        except (OSError, ValueError) as exc:
            raise ValueError(f'{path}: {exc}') from exc
        project = report['project']
        if project in projects:
            raise ValueError(f'{path}: duplicate fixture project {project}')
        projects.add(project)
        reports.append(dict(result=str(path), result_sha256=hashlib.sha256(raw).hexdigest(), **report))
    return dict(archive=str(archive), archive_sha256=archive_digest, archive_source_revision=revision,
                binary_sha256=binaries, checks=sum(report['checks'] for report in reports), results=reports)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('archive', type=Path, help='local installation archive')
    parser.add_argument('results', metavar='RESULTS.json', type=Path, nargs='+',
                        help='results from the installed development fixtures')
    args = parser.parse_args()
    try:
        report = check_matrix(args.archive, args.results)
    except (OSError, EOFError, ValueError, tarfile.TarError) as exc:
        parser.exit(1, f'{parser.prog}: {exc}\n')
    print(json.dumps(report, indent=2))


if __name__ == '__main__':
    main()
