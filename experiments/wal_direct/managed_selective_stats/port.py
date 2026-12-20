"""Port the historical projection to the exact measured 0d7f139 child image."""
import hashlib
import json
from pathlib import Path
import re
import subprocess
import tempfile

REPLAY_TABLE = '05fb1a62c7822b2a39533a7e856f18a8d0327f280e004d247e5421dd51affce2'
REPLAY_ENGINE = 'a5e01e9615517f98f04a1d2eef87fb1c59ee7a559b6ea1b2c910be6c164bb81f'
UPSTREAM = '8180647d4535fdb1ed223f92f301ba6094a8ec3e'
RELEASE_CATALOG = 'af8189311e0db7e5bc6f94770ea75db1dcad1145c1379696d111f88b21b02538'
LEGACY = '3b37b3407b66816068b1f3b5ad44a5490662a4187095e1ebdfb198dc501611da'
CATALOG = 'pg_lake_table/src/fdw/data_files_catalog.c'
PRUNING = 'pg_lake_table/src/fdw/data_file_pruning.c'
SNAPSHOT = 'pg_lake_table/src/fdw/snapshot.c'
EXPECTED = {
    CATALOG: '7881e9879ced3a4868dda967cb71e329c81793eb339442269cc252780f50c6ef',
    PRUNING: '91afd9dfeec1693cd3cb0622f04dff5015d465f14a4901ed1db7a1ba33169ecb',
    SNAPSHOT: '3593c77ffff95728aef79a384869c2e887e6ba2cdc9396069bc18ce24a6b734f',
}


def digest(data):
    return hashlib.sha256(data).hexdigest()


def replace_once(source, old, new):
    if source.count(old) != 1:
        raise RuntimeError(f'unexpected native source anchor {old!r}')
    return source.replace(old, new, 1)


def project(sources, upstream_catalog, legacy, *, profile=True):
    expected = EXPECTED if profile else {**EXPECTED, CATALOG: RELEASE_CATALOG}
    if {name: digest(raw) for name, raw in sources.items()} != expected or digest(legacy) != LEGACY:
        raise RuntimeError('expected exact native inputs and historical projection source')
    # Run the pinned historical source transform against scratch copies. Its
    # build/install tail is deliberately excluded. Patchset-v2 already has guc.h.
    with tempfile.TemporaryDirectory() as scratch:
        base = Path(scratch)
        (base / Path(CATALOG).name).write_bytes(upstream_catalog)
        for name in (PRUNING, SNAPSHOT):
            (base / Path(name).name).write_bytes(sources[name])
        code = legacy.decode().split('record=dict(experimental=True', 1)[0]
        code = replace_once(code, "base=Path('/opt/pg_lake/pg_lake_table/src/fdw')", f'base=Path({scratch!r})')
        code = replace_once(code, '39c2f3e4eadfa0b339cc871f8b57a489ae5f35ca5a0c3261c0fff95b77b5f080',
                            EXPECTED[SNAPSHOT])
        transformed = {}
        exec(compile(code, 'pinned selective_stats/patch.py', 'exec'), transformed)
    catalog = transformed['source']['data_files_catalog.c']
    pruning = transformed['source']['data_file_pruning.c']
    snapshot = transformed['source']['snapshot.c']
    snapshot = replace_once(snapshot, '#include "miscadmin.h"\n#include "utils/guc.h"\n#include "utils/snapmgr.h"',
                            '#include "miscadmin.h"')
    declaration = 'extern List *LakeDirectRestrictedFiles(Oid relationId,Snapshot snapshot,List *restrictions);'
    snapshot = replace_once(snapshot, declaration + '\n', '')
    includes = list(re.finditer(r'^#include [^\n]+$', snapshot, re.M))
    end = includes[-1].end()
    snapshot = snapshot[:end] + '\n\n' + declaration + snapshot[end:]
    # Scope this experiment to a single local bigint key attribute (id in the
    # fixture). Any other restriction takes the original full loader.
    old = re.search(r' List \*vars=ColumnsUsedInRestrictions.*? return ids;', pruning, re.S)
    if old is None:
        raise RuntimeError('missing historical field selector')
    pruning = replace_once(pruning, old[0], ''' List *vars = ColumnsUsedInRestrictions(relationId, restrictions);
 if (list_length(vars) != 1)
  return NIL;
 Var *key = linitial_node(Var, vars);
 if (key->varattno != 1 || key->varlevelsup != 0 || key->vartype != INT8OID ||
     get_attnum(relationId, "id") != key->varattno)
  return NIL;
 List *fields = GetRegisteredFieldForAttributes(relationId, list_make1_int(key->varattno));
 if (list_length(fields) != 1)
  return NIL;
 DataFileSchemaField *field = linitial(fields);
 return field->id > 0 ? list_make1_int(field->id) : NIL;''')
    if profile:
        catalog = replace_once(catalog, '#include "postgres.h"',
                               '#include "postgres.h"\n#include "/opt/lake-native-profile/profile.h"')
        # Keep the measured stage IDs and count each call to the shared loader once.
        body = catalog.index('\nLakeDirectCatalogFiles(')
        opening = catalog.index('\n{', body) + 2
        catalog = catalog[:opening] + '''
 const bool profile = LnpEnabled;
 LnpMark mark = {0};
 if (profile)
  mark = LnpEnter();
''' + catalog[opening:]
        close = catalog.index('\n\treturn dataFilesHash;', opening)
        catalog = catalog[:close] + '''
 if (profile)
  LnpLeave(mark, forUpdate ? 8 : 21, hash_get_num_entries(dataFilesHash));
''' + catalog[close:]
    else:
        trace = re.search(r'\n const char \*trace=.*?forUpdate\);', catalog, re.S)
        if trace is None:
            raise RuntimeError('expected historical trace block')
        catalog = replace_once(catalog, trace[0], '')
    return {CATALOG: catalog.encode(), PRUNING: pruning.encode(), SNAPSHOT: snapshot.encode()}


def main():
    source = Path('/opt/pg_lake')
    pg_config = '/usr/bin/pg_config'

    def pg_path(flag):
        return Path(subprocess.check_output([pg_config, flag], text=True).strip())

    share = pg_path('--sharedir') / 'pg_lake'
    library_dir = pg_path('--pkglibdir')
    table = library_dir / 'pg_lake_table.so'
    engine = library_dir / 'pg_lake_engine.so'
    marker_path = share / 'lake-managed-replay-profile.json'
    marker = json.loads(marker_path.read_bytes())
    if (marker['upstream'], marker['libraries']['pg_lake_table'], marker['libraries']['pg_lake_engine']) != (
            UPSTREAM, REPLAY_TABLE, REPLAY_ENGINE):
        raise RuntimeError('expected measured 0d7f139 replay image')
    if (digest(table.read_bytes()), digest(engine.read_bytes())) != (REPLAY_TABLE, REPLAY_ENGINE):
        raise RuntimeError('measured replay library identity changed')
    upstream = subprocess.check_output(['git', '-C', str(source), 'show', f'{UPSTREAM}:{CATALOG}'])
    legacy = Path(__file__).with_name('legacy.py').read_bytes()
    output = project({name: (source / name).read_bytes() for name in EXPECTED}, upstream, legacy)
    for name, data in output.items():
        (source / name).write_bytes(data)
    module = source / 'pg_lake_table'
    subprocess.run(['make', '-C', str(module), '-j2', 'pg_lake_table.so', 'with_llvm=no',
                    'PG_CONFIG=' + pg_config], check=True)
    table.write_bytes((module / 'pg_lake_table.so').read_bytes())
    marker['libraries']['pg_lake_table'] = digest(table.read_bytes())
    marker['managed_selective_stats'] = dict(base_table=REPLAY_TABLE, legacy_source=LEGACY,
        adapter_sha256=digest(Path(__file__).read_bytes()),
        sources={name: dict(before=EXPECTED[name], after=digest(data)) for name, data in output.items()})
    marker_path.write_text(json.dumps(marker, indent=2) + '\n')


if __name__ == '__main__':
    main()
