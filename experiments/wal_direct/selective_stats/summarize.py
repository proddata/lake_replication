#!/usr/bin/env python3
"""Derive compact selective-statistics results from a local run manifest."""
import argparse
import hashlib
import json
from pathlib import Path
import statistics

PHASES = ('before_compaction', 'after_compaction')


def summarize(manifest):
    runtimes = {}
    runs = []
    for entry in manifest['runs']:
        path = Path(entry['path'])
        raw = path.read_bytes()
        data = json.loads(raw)
        accepted = (data['status'] == 'passed' and data['cleanup_returncode'] == 0
                    and all(check['passed'] for check in data['checks']))
        if not accepted and entry['kind'] != 'maintenance':
            raise ValueError('unaccepted correctness/profile fixture: ' + str(path))
        identity = {key: data[key] for key in (
            'images', 'native_runtime', 'prelock_native_runtime',
            'selective_stats_native_runtime', 'stage_runtime') if key in data}
        runtime = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
        runtimes[runtime] = identity
        result = {key: entry[key] for key in ('kind', 'candidate', 'round', 'label') if key in entry}
        result.update(raw_result_path=str(path), raw_result_sha256=hashlib.sha256(raw).hexdigest(),
                      status=data['status'], cleanup_returncode=data['cleanup_returncode'],
                      checks=len(data['checks']), runtime=runtime,
                      failed_checks=[check for check in data['checks'] if not check['passed']],
                      source_commit=data['source_commit'],
                      tracked_worktree_diff_sha256=data['tracked_worktree_diff_sha256'])
        for key in ('error', 'scan_traces', 'final_rows_sha256'):
            if key in data:
                result[key] = data[key]
        if entry['kind'] in ('profile', 'diagnostic'):
            result['phases'] = {}
            for phase in PHASES:
                windows = [w for w in data['windows'] if w['phase'] == phase]
                metrics = dict(windows=len(windows),
                    total_cgroup_cpu_seconds=statistics.median(sum(w['cpu_seconds'].values()) for w in windows),
                    worker_wall_seconds=statistics.median(w['worker_wall_seconds'] for w in windows))
                if entry['kind'] == 'diagnostic':
                    counters = [w['native_stages'] for w in windows]
                    if any(n['unfinished_depth'] or n['exit_code'] or n['aborted_calls'] for n in counters):
                        raise ValueError('unfinished native counters')
                    metrics['catalog_self_cpu_seconds'] = statistics.median(
                        next(s['self_backend_cpu_seconds'] for s in n['stages'] if s['name'] == 'catalog_load')
                        for n in counters)
                    metrics['locking_catalog_loads'] = statistics.median(
                        next(s['amount'] for s in n['stages'] if s['name'] == 'catalog_load') for n in counters)
                result['phases'][phase] = metrics
        if entry['kind'] == 'maintenance':
            result['offered_transactions_per_second'] = data['offered_transactions_per_second']
            for key in ('deadlock_retries', 'maximum_retries_for_one_publication', 'maintenance_diagnostic_error'):
                if key in data:
                    result[key] = data[key]
            result['vacuum_events'] = len(data.get('vacuum_events', []))
            result['observed_compaction_drops'] = len(data.get('observed_compaction_drops', []))
            measurement = data.get('measurement', {})
            result['measurement'] = {k: v for k, v in measurement.items()
                if k not in ('before', 'after', 'samples', 'retained_wal_samples_bytes',
                             'object_operations', 'application_xids')}
            result['measurement']['memory_events'] = {
                service: resource['memory_events'] for service, resource in measurement.get('after', {}).items()}
            # A failed run has no completed-workload CPU total. Preserve its
            # last observations separately rather than inventing that total.
            if data.get('failure_resources'):
                result['failure_memory_events'] = {
                    service: resource['memory_events'] for service, resource in data['failure_resources'].items()}
            samples = data.get('file_samples', [])
            result['last_file_sample'] = {k: v for k, v in samples[-1].items() if k != 'activity'} if samples else None
        runs.append(result)
    pairs = {}
    profiles = [r for r in runs if r['kind'] == 'profile']
    if profiles:
        for phase in PHASES:
            values = {metric: [] for metric in ('total_cgroup_cpu_seconds', 'worker_wall_seconds')}
            for number in (1, 2, 3):
                pair = [r for r in profiles if r['round'] == number]
                if len(pair) != 2 or {r['candidate'] for r in pair} != {False, True}:
                    raise ValueError('three complete baseline/candidate pairs required')
                baseline = next(r for r in pair if not r['candidate'])['phases'][phase]
                candidate = next(r for r in pair if r['candidate'])['phases'][phase]
                for metric in values:
                    values[metric].append(100 * (1 - candidate[metric] / baseline[metric]))
            pairs[phase] = {metric: dict(individual=vs, median=statistics.median(vs),
                minimum=min(vs), maximum=max(vs)) for metric, vs in values.items()}
    return dict(_retention=dict(kind='compact derived experiment summary',
                    raw_archive=manifest.get('raw_archive'),
                    detail='Raw windows, logs, source captures and sampling timelines retained in the archive.'),
                scope='Opt-in native mutation statistics projection; unchanged coordinated locking',
                runtimes=runtimes, runs=runs, paired_reduction_percent=pairs,
                current_passing_checks=sum(r['checks'] - len(r['failed_checks']) for r in runs
                    if r['kind'] != 'maintenance' or r['candidate']),
                passing_checks_by_kind={kind: sum(r['checks'] - len(r['failed_checks'])
                    for r in runs if r['kind'] == kind) for kind in sorted({r['kind'] for r in runs})},
                limits=['Local ARM64; no production/default behavior change.',
                        'Fixed-batch pairs are descriptive; post-compaction differences vary.',
                        'Diagnostic backend CPU excludes engine and other PostgreSQL processes.',
                        'Maintenance comparisons against prior v14 runs are sequential historical observations.'])


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('manifest', type=Path)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    args.output.write_text(json.dumps(summarize(json.loads(args.manifest.read_text())), indent=2) + '\n')
