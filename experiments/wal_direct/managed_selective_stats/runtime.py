"""Build the guarded projection over the exact uninstrumented release runtime."""
import json
from pathlib import Path
import subprocess

from port import CATALOG, EXPECTED, UPSTREAM, digest, project

BASE_LIBRARIES = {
    'pg_lake_engine': '7c7b882c27c91382117bfc4bf4d43167878dfc7879a5f8846c38d75a34374380',
    'pg_lake_table': 'eb6a2c526eb7a60fdb3bc6ca2ed7661d5ba5d3c45afdd686795af5f858016792',
    'pg_lake_iceberg': '607b796f36401b8cc0140b43bd194d38b6e32de6f0002b44fb5675e7ea3e9b0c',
}
PATCHSET = 'lake-replication-local-catalog-v2'
PATCH_SHA = '8d8327bed781859cba559cc834878b3f3f58058859372ad3ef3dc7f1c8208533'
MARKER = 'lake-managed-selective-runtime.json'


def main():
    pg_config = '/usr/bin/pg_config'
    source = Path('/opt/pg_lake')
    inputs = Path(__file__).resolve().parent
    revision = subprocess.check_output(['git', '-C', str(source), 'rev-parse', 'HEAD'], text=True).strip()
    libdir = Path(subprocess.check_output([pg_config, '--pkglibdir'], text=True).strip())
    share = Path(subprocess.check_output([pg_config, '--sharedir'], text=True).strip()) / 'pg_lake'
    release_marker = json.loads((share / 'lake-replication-patchset.json').read_bytes())
    if (revision, release_marker['patchset'], release_marker['patch_sha256'], release_marker['state']) != (
            UPSTREAM, PATCHSET, PATCH_SHA, 'after'):
        raise RuntimeError('expected the applied direct-default-v2 patchset and upstream revision')
    libraries = {name: libdir / f'{name}.so' for name in BASE_LIBRARIES}
    if {name: digest(path.read_bytes()) for name, path in libraries.items()} != BASE_LIBRARIES:
        raise RuntimeError('expected exact original direct-default-v2 libraries')
    before = {name: (source / name).read_bytes() for name in EXPECTED}
    after = project(before, before[CATALOG], (inputs / 'legacy.py').read_bytes(), profile=False)
    for name, data in after.items():
        (source / name).write_bytes(data)
    module = source / 'pg_lake_table'
    subprocess.run(['make', '-C', str(module), '-j2', 'pg_lake_table.so', 'with_llvm=no',
                    'PG_CONFIG=' + pg_config], check=True)
    libraries['pg_lake_table'].write_bytes((module / 'pg_lake_table.so').read_bytes())
    marker = dict(upstream=revision, patchset=release_marker, base_libraries=BASE_LIBRARIES,
                  libraries={name: digest(path.read_bytes()) for name, path in libraries.items()},
                  sources={name: dict(before=digest(before[name]), after=digest(data)) for name, data in after.items()},
                  inputs={name: digest((inputs / name).read_bytes()) for name in ('runtime.py', 'port.py', 'legacy.py')})
    (share / MARKER).write_text(json.dumps(marker, indent=2) + '\n')


if __name__ == '__main__':
    main()
