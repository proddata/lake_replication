#!/usr/bin/env python3
"""Opt-in active statement snapshots for read-only native scans; preserve write snapshots."""
import hashlib
import json
from pathlib import Path
import subprocess

base = Path('/opt/pg_lake/pg_lake_table')
path = base / 'src/fdw/snapshot.c'
selector = json.loads(Path('/usr/share/pg_lake/lake-direct-selective-stats.json').read_text())
expected = selector['sources']['pg_lake_table/src/fdw/snapshot.c']['after']
source = path.read_text()
if hashlib.sha256(source.encode()).hexdigest() != expected:
    raise RuntimeError('unsupported snapshot source')
library = Path(subprocess.check_output(['/usr/bin/pg_config', '--pkglibdir'], text=True).strip()) / 'pg_lake_table.so'
before_library = hashlib.sha256(library.read_bytes()).hexdigest()
if before_library != selector['library_after_sha256']:
    raise RuntimeError('unsupported native library')
old = 'Snapshot\tpostgresSnapshot = GetTransactionSnapshot();'
new = '''const char *statementSnapshot = GetConfigOptionByName("lake_direct.statement_snapshot", NULL, true);
    bool stableRead = statementSnapshot && strcmp(statementSnapshot, "on") == 0
        && resultRelationId == InvalidOid && ActiveSnapshotSet();
    Snapshot postgresSnapshot = stableRead ? GetActiveSnapshot() : GetTransactionSnapshot();'''
if source.count(old) != 1:
    raise RuntimeError('unexpected snapshot entry point')
source = source.replace(old, new, 1)
path.write_text(source)
subprocess.run(['make', '-C', str(base), '-j2', 'pg_lake_table.so', 'with_llvm=no',
                'PG_CONFIG=/usr/bin/pg_config'], check=True)
library.write_bytes((base / 'pg_lake_table.so').read_bytes())
record = dict(experimental=True,
    scope='Opt-in read-only scan uses caller active statement snapshot; result-relation mutation scans retain fresh snapshots.',
    source='pg_lake_table/src/fdw/snapshot.c', before_sha256=expected,
    after_sha256=hashlib.sha256(source.encode()).hexdigest(),
    library_before_sha256=before_library,
    library_after_sha256=hashlib.sha256(library.read_bytes()).hexdigest())
Path('/usr/share/pg_lake/lake-direct-read-snapshot.json').write_text(json.dumps(record, indent=2) + '\n')
