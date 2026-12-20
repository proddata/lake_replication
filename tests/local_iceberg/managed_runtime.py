"""Verify a managed reader prerequisite against the installed files and archive."""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import re
import tarfile

from probe import ROOT
from session import Session

PREREQUISITE_DIR = ROOT / 'deploy/pg_lake'
LIBRARIES = ('pg_lake_iceberg', 'pg_lake_table')
PROJECTION_MANIFEST = 'patchset-ordered-projection.json'
PROJECTION_SETTING = 'lake_direct.selective_stats'


def candidate_image():
    image_id = os.environ.get('LAKE_PILOT_RUNTIME_IMAGE_ID')
    if image_id is not None and not re.fullmatch(r'sha256:[0-9a-f]{64}', image_id):
        raise ValueError('LAKE_PILOT_RUNTIME_IMAGE_ID must be the exact candidate image ID')
    return image_id


def archive_input(bundle, path):
    suffix = '/PG_LAKE_PREREQUISITE/' + path
    member, = [entry for entry in bundle.getmembers() if entry.name.endswith(suffix)]
    if not member.isfile():
        raise ValueError(f'bundle prerequisite is not a regular file: {path}')
    with bundle.extractfile(member) as data:
        return data.read()


def verify_reader_runtime(probe, libraries, manifest_name='patchset.json'):
    marker = json.loads(probe.command(probe.compose + ['exec', '-T', 'postgres', 'sh', '-ec',
        'cat "$(pg_config --sharedir)/pg_lake/lake-replication-patchset.json"']).stdout)
    probe.evidence['reader_snapshot_runtime'] = marker
    with tarfile.open(probe.archive, 'r:gz') as bundle:
        manifest_bytes = archive_input(bundle, manifest_name)
        manifest = json.loads(manifest_bytes)
        patch_bytes = archive_input(bundle, manifest['patch'])
        for name, content in ((manifest_name, manifest_bytes), (manifest['patch'], patch_bytes)):
            probe.check(f'archive prerequisite {name} matches the fixture checkout',
                        hashlib.sha256(content).hexdigest(),
                        hashlib.sha256((PREREQUISITE_DIR / name).read_bytes()).hexdigest())
    probe.check('archive prerequisite patch matches its manifest',
                hashlib.sha256(patch_bytes).hexdigest(), manifest['patch_sha256'])
    probe.check('archive prerequisite supports the selected upstream revision',
                probe.evidence['pg_lake_revision'] in manifest['upstream_revisions'], True)
    probe.check('runtime marker matches the archived prerequisite',
                {key: marker[key] for key in ('patchset', 'upstream_revision', 'patch_sha256', 'manifest_sha256', 'state')},
                dict(patchset=manifest['patchset'], upstream_revision=probe.evidence['pg_lake_revision'],
                     patch_sha256=manifest['patch_sha256'], manifest_sha256=hashlib.sha256(manifest_bytes).hexdigest(),
                     state='after'))
    probe.check('runtime marker has all required prerequisite libraries', sorted(marker['libraries']), sorted(LIBRARIES))
    probe.check('runtime marker identifies the installed prerequisite libraries',
                {name: libraries[name] for name in LIBRARIES}, marker['libraries'])
    probe.check('installed pg_config matches the runtime marker',
                probe.command(probe.compose + ['exec', '-T', 'postgres', 'pg_config', '--version']).stdout.strip(),
                marker['postgres_version'])
    return marker


def library_hashes(lines):
    return {Path(path).stem: digest for digest, path in (line.split(maxsplit=1) for line in lines)}


def verify_candidate(probe, image_id):
    source_commit = probe.evidence['source_commit']
    probe.command(['git', '-C', str(ROOT), 'verify-commit', source_commit])
    probe.check('signed candidate fixture checkout is clean', probe.evidence['worktree_status'], [])
    probe.check('candidate runtime is the selected exact image',
                probe.evidence['images']['PUSH_PG_LAKE_IMAGE']['id'], image_id)
    checksum = probe.archive.with_name(probe.archive.name + '.sha256').read_text().split()
    if (len(checksum) != 2 or not re.fullmatch('[0-9a-f]{64}', checksum[0]) or
            checksum[1].lstrip('*') != probe.archive.name):
        raise ValueError('invalid candidate archive checksum sidecar')
    probe.check('candidate archive checksum matches the expected bytes', probe.evidence['archive_sha256'], checksum[0])


def verify_running_image(probe, image_id):
    for service in ('postgres', 'pgduck'):
        container = probe.command(probe.compose + ['ps', '-q', service]).stdout.strip()
        if not container:
            raise RuntimeError(f'candidate {service} container is unavailable')
        actual = probe.command(['docker', 'container', 'inspect', '--format', '{{.Image}}', container]).stdout.strip()
        probe.check(f'{service} runs the selected exact candidate image', actual, image_id)


def installed_library_hashes(probe):
    lines = probe.command(probe.compose + ['exec', '-T', 'postgres', 'sh', '-ec',
        'sha256sum "$(pg_config --pkglibdir)"/pg_lake*.so']).stdout.splitlines()
    probe.evidence['native_runtime_library_sha256'] = lines
    return library_hashes(lines)


def configure_ordered_projection(probe, *, enable):
    if enable:
        probe.sql(f"ALTER ROLE native_worker IN DATABASE capture SET {PROJECTION_SETTING}='on'")
    args = probe.sql_args()
    args[args.index('-U') + 1] = 'native_worker'
    with closing(Session(args)) as worker:
        verify_projection_setting(probe, worker, 'native_worker', 'on' if enable else 'off')


def verify_projection_setting(probe, session, login, expected):
    # Invoke the actual table module before inspecting the setting, since
    # SHOW alone also succeeds on an unregistered custom placeholder.
    session.query("SELECT lake_iceberg.table_size('pg_catalog.pg_class'::regclass)")
    probe.check(f'loaded ordered projection setting for {login}', session.query(f'''
        SELECT session_user || ':' || setting || ':' || vartype || ':' || context || ':' || boot_val
        FROM pg_settings WHERE name='{PROJECTION_SETTING}' '''), [f'{login}:{expected}:bool:superuser:off'])
