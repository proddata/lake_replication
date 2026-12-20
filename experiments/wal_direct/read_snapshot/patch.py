#!/usr/bin/env python3
"""Opt-in active statement snapshots for read-only native scans; preserve write snapshots."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys

base = Path('/opt/pg_lake/pg_lake_table')
path = base / 'src/fdw/snapshot.c'
if sys.argv[1:] == ['--managed-base']:
    # Pinned snapshot source and pg_lake_table.so observed on the managed M3 baseline image.
    expected = '39c2f3e4eadfa0b339cc871f8b57a489ae5f35ca5a0c3261c0fff95b77b5f080'
    expected_library = '3ee74ab3e71c025fd09715ea7f90d1656dc24f6080a321086a5d42d4de515fc8'
elif not sys.argv[1:]:
    selector = json.loads(Path('/usr/share/pg_lake/lake-direct-selective-stats.json').read_text())
    expected = selector['sources']['pg_lake_table/src/fdw/snapshot.c']['after']
    expected_library = selector['library_after_sha256']
else:
    raise SystemExit('usage: patch.py [--managed-base]')
source = path.read_text()
if hashlib.sha256(source.encode()).hexdigest() != expected:
    raise RuntimeError('unsupported snapshot source')
library = Path(subprocess.check_output(['/usr/bin/pg_config', '--pkglibdir'], text=True).strip()) / 'pg_lake_table.so'
before_library = hashlib.sha256(library.read_bytes()).hexdigest()
if before_library != expected_library:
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
marker = Path('/usr/share/pg_lake/lake-direct-read-snapshot.json')
marker.parent.mkdir(parents=True, exist_ok=True)
marker.write_text(json.dumps(record, indent=2) + '\n')
