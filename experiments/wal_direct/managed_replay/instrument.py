"""Install catalog and class-101 clocks over the pinned patchset-v2 image."""
import hashlib
import json
from pathlib import Path
import re
import subprocess

UPSTREAM = '8180647d4535fdb1ed223f92f301ba6094a8ec3e'
BASE_LIBRARIES = {
    'pg_lake_engine': '7c7b882c27c91382117bfc4bf4d43167878dfc7879a5f8846c38d75a34374380',
    'pg_lake_table': 'eb6a2c526eb7a60fdb3bc6ca2ed7661d5ba5d3c45afdd686795af5f858016792',
    'pg_lake_iceberg': '607b796f36401b8cc0140b43bd194d38b6e32de6f0002b44fb5675e7ea3e9b0c',
}
SOURCES = {
    'pg_lake_engine/src/csv/csv_writer.c': 'b8b0e5b25f8a834f91b0a9c1f04251d0db5501d1bc1aa3800c6f95d2285e32fd',
    'pg_lake_table/src/fdw/data_files_catalog.c': 'af8189311e0db7e5bc6f94770ea75db1dcad1145c1379696d111f88b21b02538',
    'pg_lake_table/src/fdw/writable_table.c': '45ac53c795bebd42907cbb3a5f553c81dd901c549fed423903db5752e343c09d',
}


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def clock_wrapper(source, name, wrapper):
    definition = re.compile(rf'(?m)^(?:HTAB \*|void)\n{name}\([^{{}};]+\)\n\{{')
    matches = list(definition.finditer(source))
    if len(matches) != 1:
        raise RuntimeError(f'unexpected definition for {name}')
    return (source[:matches[0].start()] + 'static '
            + source[matches[0].start():matches[0].end()].replace(name, 'ReplayOriginal' + name, 1)
            + source[matches[0].end():] + '\n' + wrapper)


def include_header(source):
    return source.replace('#include "postgres.h"',
                          '#include "postgres.h"\n#include "/opt/lake-native-profile/profile.h"', 1)


def instrument(source, diagnostics):
    for key, expected in SOURCES.items():
        if digest(source / key) != expected:
            raise RuntimeError(f'unexpected source hash for {key}')
    engine, catalog, writable = (source / name for name in SOURCES)
    registry = (diagnostics / 'registry.c').read_text()
    registry = registry.replace('"jsonb_populate_record"', '"jsonb_populate_record", "catalog_load_read_only"')
    registry = registry.replace('LnpCounters[21]', 'LnpCounters[22]').replace('metric >= 21', 'metric >= 22').replace('i<21', 'i<22')
    registry = registry.replace('mode > 3', 'mode > 4').replace('mode == 3', 'mode >= 3')
    registry = registry.replace('(mode!=2)', '(mode != 2 && mode != 4)')
    engine.write_text(engine.read_text() + '\n' + registry)
    catalog.write_text(clock_wrapper(include_header(catalog.read_text()),
        'GetTableDataFilesHashFromCatalog', '''
HTAB *
GetTableDataFilesHashFromCatalog(Oid relationId, bool dataOnly, bool newFilesOnly,
                                bool forUpdate, char *orderBy, Snapshot snapshot,
                                List *partitionTransforms, bool skipColumnStats)
{
    const bool enabled = LnpEnabled;
    LnpMark mark = {0};
    if (enabled)
        mark = LnpEnter();
    HTAB *result = ReplayOriginalGetTableDataFilesHashFromCatalog(relationId,
        dataOnly, newFilesOnly, forUpdate, orderBy, snapshot, partitionTransforms, skipColumnStats);
    if (enabled)
        LnpLeave(mark, forUpdate ? 8 : 21, hash_get_num_entries(result));
    return result;
}
'''))
    writable.write_text(clock_wrapper(include_header(writable.read_text()), 'LockTableForUpdate', '''
void
LockTableForUpdate(Oid relationId)
{
    if (!LnpEnabled)
    {
        ReplayOriginalLockTableForUpdate(relationId);
        return;
    }
    LnpMark mark = LnpEnter();
    ReplayOriginalLockTableForUpdate(relationId);
    LnpLeave(mark, 12, 1);
}
'''))


def main():
    source = Path('/opt/pg_lake')
    diagnostics = Path(__file__).resolve().parent
    revision = subprocess.check_output(['git', '-C', str(source), 'rev-parse', 'HEAD'], text=True).strip()
    if revision != UPSTREAM:
        raise RuntimeError(f'unexpected pg_lake revision {revision}')
    pg_config = '/usr/bin/pg_config'
    library_dir = Path(subprocess.check_output([pg_config, '--pkglibdir'], text=True).strip())
    share = Path(subprocess.check_output([pg_config, '--sharedir'], text=True).strip()) / 'pg_lake'
    patchset = json.loads((share / 'lake-replication-patchset.json').read_text())
    if patchset['patchset'] != 'lake-replication-local-catalog-v2':
        raise RuntimeError('unexpected release patchset')
    libraries = {name: library_dir / f'{name}.so' for name in BASE_LIBRARIES}
    if {name: digest(path) for name, path in libraries.items()} != BASE_LIBRARIES:
        raise RuntimeError('release base library hashes differ from the ordered hour')
    instrument(source, diagnostics)
    for module in ('pg_lake_engine', 'pg_lake_table'):
        subprocess.run(['make', '-C', str(source / module), '-j2', module + '.so',
                        'with_llvm=no', 'PG_CONFIG=' + pg_config], check=True)
        libraries[module].write_bytes((source / module / (module + '.so')).read_bytes())
    marker = dict(upstream=revision, base_libraries=BASE_LIBRARIES, patchset=patchset,
                  libraries={name: digest(path) for name, path in libraries.items()},
                  sources={name: dict(before=before, after=digest(source / name)) for name, before in SOURCES.items()},
                  instrumentation_inputs={name: digest(diagnostics / name)
                                          for name in ('instrument.py', 'registry.c', 'profile.h')})
    (share / 'lake-managed-replay-profile.json').write_text(json.dumps(marker, indent=2) + '\n')


if __name__ == '__main__':
    main()
