#!/usr/bin/env python3
"""Verify, apply and rebuild the pinned pg_lake prerequisite patchset offline."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess

HERE = Path(__file__).resolve().parent
PROFILES = {'default': 'patchset.json', 'ordered-projection': 'patchset-ordered-projection.json'}
MODULES = ('pg_lake_iceberg', 'pg_lake_table')


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def command(args, **kwargs):
    return subprocess.run(args, check=True, text=True, **kwargs)


def read_manifest(profile):
    manifest_path = HERE / PROFILES[profile]
    manifest = json.loads(manifest_path.read_text())
    patch = HERE / manifest['patch']
    if digest(patch) != manifest['patch_sha256']:
        raise ValueError('patch checksum differs from manifest')
    return manifest, digest(manifest_path)


def inspect(source, profile='default'):
    manifest, manifest_hash = read_manifest(profile)
    revision = command(['git', '-C', str(source), 'rev-parse', 'HEAD'], capture_output=True).stdout.strip()
    if revision not in manifest['upstream_revisions']:
        raise ValueError('unsupported pg_lake revision: ' + revision)
    actual = {name: digest(source / name) for name in manifest['files']}
    states = [state for state in ('before', 'after') if all(
        actual[name] == hashes[state + '_sha256'] for name, hashes in manifest['files'].items())]
    if len(states) != 1:
        raise ValueError('pg_lake patch files are modified or only partly patched')
    # Upstream builds modify nested submodules; only parent-tree changes could
    # contaminate the modules rebuilt here. The exact patch files are hashed above.
    changed = command(['git', '-C', str(source), 'diff', '--name-only', '--ignore-submodules=all', 'HEAD'], capture_output=True).stdout.splitlines()
    if set(changed) - set(manifest['files']):
        raise ValueError('unrelated tracked pg_lake source changes')
    return manifest, dict(patchset=manifest['patchset'], upstream_revision=revision,
                         patch_sha256=manifest['patch_sha256'], state=states[0],
                         manifest_sha256=manifest_hash)


def apply(source, profile='default'):
    manifest, report = inspect(source, profile)
    if report['state'] == 'before':
        patch = str(HERE / manifest['patch'])
        command(['git', '-C', str(source), 'apply', '--check', patch])
        command(['git', '-C', str(source), 'apply', patch])
    _, report = inspect(source, profile)
    if report['state'] != 'after':
        raise ValueError('patch did not produce the expected source hashes')
    return report


def postgres():
    pg_config = shutil.which(os.environ.get('PG_CONFIG', 'pg_config'))
    if not pg_config:
        raise ValueError('pg_config is required')
    version = command([pg_config, '--version'], capture_output=True).stdout.strip()
    if not version.startswith('PostgreSQL 18.'):
        raise ValueError('the runtime prerequisite requires PostgreSQL 18')
    return pg_config, version


def verify(profile='default'):
    """Read installed files only. The trusted profile comes from the bundle."""
    manifest, manifest_hash = read_manifest(profile)
    pg_config, version = postgres()
    share = Path(command([pg_config, '--sharedir'], capture_output=True).stdout.strip())
    library_dir = Path(command([pg_config, '--pkglibdir'], capture_output=True).stdout.strip())
    marker = json.loads((share / 'pg_lake/lake-replication-patchset.json').read_text())
    if not isinstance(marker, dict) or marker.get('upstream_revision') not in manifest['upstream_revisions']:
        raise ValueError('unsupported installed pg_lake revision')
    expected = dict(patchset=manifest['patchset'], manifest_sha256=manifest_hash,
                    patch_sha256=manifest['patch_sha256'], state='after', postgres_version=version,
                    libraries={module: digest(library_dir / (module + '.so')) for module in MODULES})
    for key, value in expected.items():
        if marker.get(key) != value:
            raise ValueError('installed pg_lake marker mismatch: ' + key)
    return marker


def install(source, jobs, profile='default'):
    pg_config, version = postgres()
    report = apply(source, profile)
    report['postgres_version'] = version
    # The header layout is shared. Build both completely before installing either.
    for module in MODULES:
        for obj in (source / module / 'src').rglob('*.o'):
            obj.unlink()
        command(['make', '-C', str(source / module), '-j' + str(jobs), module + '.so', 'with_llvm=no', 'PG_CONFIG=' + pg_config])
    library_dir = Path(command([pg_config, '--pkglibdir'], capture_output=True).stdout.strip())
    for module in MODULES:
        target = library_dir / (module + '.so')
        temporary = target.with_suffix('.so.patchset-new')
        try:
            shutil.copy2(source / module / (module + '.so'), temporary)
            os.replace(temporary, target)
        finally:
            temporary.unlink(missing_ok=True)
    report['libraries'] = {module: digest(library_dir / (module + '.so')) for module in MODULES}
    share = Path(command([pg_config, '--sharedir'], capture_output=True).stdout.strip())
    marker = share / 'pg_lake/lake-replication-patchset.json'
    marker.parent.mkdir(parents=True, exist_ok=True)
    marker.write_text(json.dumps(report, indent=2) + '\n')
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=['check', 'apply', 'install', 'verify'])
    parser.add_argument('--profile', choices=PROFILES, default='default')
    parser.add_argument('--source', type=Path)
    parser.add_argument('--jobs', type=int, default=2)
    args = parser.parse_args()
    if args.jobs < 1:
        parser.error('--jobs must be positive')
    try:
        if args.mode == 'verify':
            if args.source:
                parser.error('verify reads the installed files and does not accept --source')
            report = verify(args.profile)
        else:
            if not args.source:
                parser.error('--source is required for ' + args.mode)
            source = args.source.resolve()
            report = (inspect(source, args.profile)[1] if args.mode == 'check' else apply(source, args.profile)
                      if args.mode == 'apply' else install(source, args.jobs, args.profile))
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        parser.error(str(exc))
    print(json.dumps(report, indent=2))


if __name__ == '__main__':
    main()
