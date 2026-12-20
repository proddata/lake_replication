"""Check the port against a local copy of the pinned vendor checkout, without Docker."""
import argparse
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

import port

ROOT = Path(__file__).resolve().parents[3]


def verify(vendor):
    with tempfile.TemporaryDirectory() as scratch:
        target = Path(scratch)
        # Use the measured generator, with the exact original inputs.
        sys.path.insert(0, str(ROOT / 'experiments/wal_direct/managed_replay'))
        import instrument
        for name in dict.fromkeys((*instrument.SOURCES, *port.EXPECTED)):
            (target / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(vendor / name, target / name)
        patch = ROOT / 'deploy/pg_lake/patches/local-catalog-runtime.patch'
        patch_body = patch.read_bytes().split(b'--- a/' + port.SNAPSHOT.encode(), 1)
        if len(patch_body) != 2:
            raise RuntimeError('expected the measured snapshot patch at the end of the patchset')
        subprocess.run(['git', 'apply', '--unsafe-paths', '-'], cwd=target, check=True,
                       input=b'--- a/' + port.SNAPSHOT.encode() + patch_body[1])
        release_inputs = {name: (target / name).read_bytes() for name in port.EXPECTED}
        instrument.instrument(target, ROOT / 'experiments/wal_direct/stage_profile')
        inputs = {name: (target / name).read_bytes() for name in port.EXPECTED}
        legacy = (ROOT / 'experiments/wal_direct/selective_stats/patch.py').read_bytes()
        upstream = (vendor / port.CATALOG).read_bytes()
        output = port.project(inputs, upstream, legacy)
        assert port.project(inputs, upstream, legacy) == output
        runtime = port.project(release_inputs, upstream, legacy, profile=False)
        assert port.project(release_inputs, upstream, legacy, profile=False) == runtime
        for name in (port.SNAPSHOT, port.PRUNING):
            assert runtime[name] == output[name]
        catalog = output[port.CATALOG].decode()
        for start, end in (('#include "/opt/lake-native-profile/profile.h"', None),
                           (' const bool profile = LnpEnabled;', '  mark = LnpEnter();'),
                           (' const char *trace=', '(unsigned long long)SPI_processed,forUpdate);'),
                           (' if (profile)\n  LnpLeave', 'hash_get_num_entries(dataFilesHash));')):
            first = catalog.index(start)
            last = catalog.index(end, first) + len(end) if end else catalog.index('\n', first)
            catalog = catalog[:first] + catalog[last:]
        assert catalog.split() == runtime[port.CATALOG].decode().split()
        assert all(b'lake_native_profile' not in raw and b'Lnp' not in raw and b'stats_trace' not in raw
                   for raw in runtime.values())

    old_catalog, candidate = (vendor / port.CATALOG).read_text(), output[port.CATALOG].decode()
    def loader_locks(source):
        start = source.index('if (forUpdate)')
        end = source.index('LEFT JOIN (', start)
        return re.findall(r'"[^"]*"', source[start:end])
    assert loader_locks(old_catalog) == loader_locks(candidate)
    for call in ('SPI_execute_snapshot(qplan,', 'snapshot,', 'FOR UPDATE',
                 'LEFT JOIN lake_table.data_file_partition_values'):
        if call in old_catalog:
            assert call in candidate
    assert candidate.count('LnpLeave(mark, forUpdate ? 8 : 21,') == 1
    assert 'LakeDirectCatalogFiles(relationId,dataOnly,newFilesOnly,forUpdate,orderBy,snapshot,partitionTransforms,skipColumnStats,NIL)' in candidate
    assert 'AND s.field_id OPERATOR(pg_catalog.=) ANY($2)' in candidate
    snapshot = output[port.SNAPSHOT].decode()
    assert 'stableRead ? GetActiveSnapshot() : GetTransactionSnapshot()' in snapshot
    assert 'selection && strcmp(selection,"on")==0 && isResultRelation && IsInternalIcebergTable(relationId)' in snapshot
    assert snapshot.count('PruneDataFiles(relationId,') == inputs[port.SNAPSHOT].count(b'PruneDataFiles(relationId,')
    print('Verified pinned sources, locking subquery, snapshot, pruning, full fallback, and shared-loader timing')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('vendor', type=Path, help='clean upstream checkout at 8180647d4535')
    verify(parser.parse_args().vendor.resolve())
