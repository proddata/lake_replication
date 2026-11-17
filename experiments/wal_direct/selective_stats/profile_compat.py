#!/usr/bin/env python3
"""Adapt a private copy of the existing CPU profiler to the candidate's shared loader."""
from pathlib import Path
p=Path('/opt/lake-native-profile/patch.py');s=p.read_text()
needle="record=dict(diagnostic_only=True,"
if s.count(needle)!=1:raise RuntimeError('unexpected profiler shape')
s=s.replace(needle,'''candidate=json.loads(Path('/usr/share/pg_lake/lake-direct-selective-stats.json').read_text())
for name, hashes in candidate['sources'].items():
 if name in expected:expected[name]=hashes['after']
functions['pg_lake_table/src/fdw/data_files_catalog.c']=[('LakeDirectCatalogFiles',8,'forUpdate ? 1 : 0')]
'''+needle,1)
p.write_text(s)
