#!/usr/bin/env python3
"""Compact same-runtime pair and reader-soak artifacts; preserve failed envelopes."""
import argparse
import hashlib
import json
from pathlib import Path
import statistics

ROOT = Path(__file__).resolve().parents[3]
HARNESS = ['wal_direct_selective_repeat.py', 'wal_direct_maintenance.py',
           'wal_direct_sizing.py', 'wal_direct_compare.py', 'benchmark.py', 'wal_direct.py', 'probe.py']
METRICS = ['application_commits', 'write_phase_seconds', 'end_to_end_seconds',
           'cpu_seconds', 'total_database_and_engine_cpu_seconds',
           'post_write_drain_seconds', 'maximum_observed_backlog_transactions',
           'observed_publication_latency_upper_bound_seconds',
           'application_commit_p99_seconds', 'wal_bytes', 'publications',
           'observed_object_requests', 'peak_observed_retained_wal_bytes',
           'final_retained_wal_bytes', 'worker_lifetime_cpu_seconds',
           'worker_lifetime_peak_rss_kib', 'cgroup_lifetime_peak_bytes']


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def summarize(indexes, archive=None):
    runs = []
    runtime = None
    harness = None
    phases = []
    for index_path in indexes:
        index = json.loads(index_path.read_text())
        if (index['status'] not in ('complete', 'error')
                or (index['phase'] == 'pairs' and index['status'] != 'complete')):
            raise ValueError('incomplete sequence: ' + str(index_path))
        phases.append(dict(phase=index['phase'], path=str(index_path), sha256=digest(index_path),
                           status=index['status'], error=index.get('error'),
                           plan=index['plan'], soak_eligible=index.get('soak_eligible'),
                           soak_gate_reason=index.get('soak_gate_reason')))
        for entry in index['runs']:
            path = ROOT / entry['evidence']
            data = json.loads(path.read_text())
            identity = dict(images=data['images'], native=data['selective_stats_native_runtime'],
                            pg_lake_revision=data['pg_lake_revision'],
                            read_snapshot=data.get('reader_snapshot_native_runtime'))
            inputs = {name: data['files_sha256']['tests/local_iceberg/' + name] for name in HARNESS}
            # The initial reader smoke precedes the final orchestration guard;
            # its source identity is retained per-run instead of pooled with pairs.
            if index['phase'] != 'smoke':
                if runtime is not None and identity != runtime:
                    raise ValueError('runtime changed between accepted pair/soak fixtures')
                if harness is not None and inputs != harness:
                    raise ValueError('executable harness changed between pair/soak fixtures')
                runtime, harness = identity, inputs
            measurement = data.get('measurement', {})
            accepted = data['status'] == 'passed' and data['cleanup_returncode'] == 0
            if accepted and not all(check['passed'] for check in data['checks']):
                raise ValueError('passing status with a failed check')
            samples = measurement.get('samples', [])
            last = samples[-1] if samples else {}
            result = dict(phase=index['phase'], round=entry['round'], enabled=entry['enabled'],
                raw_result_path=entry['evidence'], raw_result_sha256=digest(path),
                status=data['status'], cleanup_returncode=data['cleanup_returncode'],
                checks=len(data['checks']), passing_checks=sum(bool(c['passed']) for c in data['checks']),
                failed_checks=[c for c in data['checks'] if not c['passed']],
                source_commit=data['source_commit'],
                tracked_worktree_diff_sha256=data['tracked_worktree_diff_sha256'],
                harness_sha256=inputs if index['phase'] == 'smoke' else None,
                selective_stats_observed=data['selective_stats_observed'],
                workload=data['workload'], writer_configuration=data['writer_configuration'],
                native_autovacuum_naptime_seconds=data['native_autovacuum_naptime_seconds'],
                error=data.get('error'), deadlock_retries=data.get('deadlock_retries'),
                maximum_retries_for_one_publication=data.get('maximum_retries_for_one_publication'),
                completed_vacuums=len(data.get('vacuum_events', [])),
                observed_compaction_drops=len(data.get('observed_compaction_drops', [])),
                final_rows_sha256=data.get('final_rows_sha256'),
                last_sample={key: last[key] for key in ['elapsed_seconds',
                    'published_application_commits', 'observed_application_commits'] if key in last},
                maximum_sampled_backlog=max([max(0, s['observed_application_commits']
                    - s['published_application_commits']) for s in samples] + [0]),
                measurement={key: measurement[key] for key in METRICS if key in measurement})
            if not accepted:
                # Never publish an incomplete run's counters as a comparable
                # completed-workload CPU total, even if a caller supplied one.
                result['measurement'].pop('cpu_seconds', None)
                result['measurement'].pop('total_database_and_engine_cpu_seconds', None)
                if 'failure_diagnostic' in measurement:
                    result['failure_diagnostic'] = measurement['failure_diagnostic']
            frontiers = data.get('file_samples', [])
            if frontiers:
                result['last_frontier_observation'] = {key: frontiers[-1][key] for key in (
                    'published_source_transactions', 'observed_source_transactions')}
            vacuum_times = [event['elapsed_seconds'] for event in data.get('vacuum_events', [])]
            if vacuum_times:
                quarter = max(1, len(vacuum_times) // 4)
                result['vacuum_elapsed_summary_seconds'] = dict(
                    median=statistics.median(vacuum_times), maximum=max(vacuum_times),
                    first_event_quarter_median=statistics.median(vacuum_times[:quarter]),
                    last_event_quarter_median=statistics.median(vacuum_times[-quarter:]))
            snapshots = [measurement['before']] if 'before' in measurement else []
            snapshots += [s['services'] for s in samples]
            snapshots += [measurement['after']] if 'after' in measurement else []
            if data.get('failure_resources'):
                snapshots.append(data['failure_resources'])
            result['resources'] = {service: dict(
                memory_max=snapshots[0][service]['memory_max'],
                swap_max=snapshots[0][service]['swap_max'],
                cpu_max=snapshots[0][service]['cpu_max'],
                lifetime_peak_bytes=max(s[service]['memory_peak_bytes'] for s in snapshots),
                maximum_swap_bytes=max(s[service]['swap_current_bytes'] for s in snapshots),
                oom_kill_delta=max(s[service]['memory_events']['oom_kill'] for s in snapshots)
                    - snapshots[0][service]['memory_events']['oom_kill'])
                for service in ['postgres', 'pgduck']} if snapshots else {}
            reader = data.get('concurrent_reader', {})
            durations = reader.get('query_elapsed_seconds', [])
            if reader.get('enabled'):
                result['reader'] = dict(queries=len(durations), errors=reader['errors'],
                    query=reader['query'], interval_seconds=reader['interval_seconds'],
                    statement_timeout_seconds=reader['statement_timeout_seconds'],
                    median_seconds=statistics.median(durations) if durations else None,
                    p95_seconds=sorted(durations)[int(.95 * (len(durations) - 1))] if durations else None,
                    maximum_seconds=max(durations) if durations else None)
            if index['phase'] == 'soak':
                # Preserve growth/recovery evidence across the write phase;
                # final drain alone can hide a progressively worsening queue.
                windows = []
                write_samples = [s for s in samples
                    if s['observed_application_commits'] < data['workload']['transactions']
                    and s['elapsed_seconds'] < measurement.get('write_phase_seconds', float('inf'))]
                last_elapsed = max([s['elapsed_seconds'] for s in write_samples] + [0])
                for start in range(0, int(last_elapsed // 600 + 1) * 600, 600):
                    group = [s for s in write_samples if start <= s['elapsed_seconds'] < start + 600]
                    if not group:
                        continue
                    backlog = [max(0, s['observed_application_commits']
                                   - s['published_application_commits']) for s in group]
                    windows.append(dict(write_minutes=[start / 60, (start + 600) / 60],
                        samples=len(group), median_backlog=statistics.median(backlog),
                        maximum_backlog=max(backlog),
                        first_sample_elapsed_seconds=group[0]['elapsed_seconds'],
                        last_sample_elapsed_seconds=group[-1]['elapsed_seconds'],
                        last_observed_application_commits=group[-1]['observed_application_commits'],
                        last_published=group[-1]['published_application_commits'],
                        peak_current_memory_bytes={service: max(s['services'][service]['memory_bytes']
                            for s in group) for service in ['postgres', 'pgduck']},
                        peak_sampled_process_pss_kib={service: max(s['services'][service]['process_pss_kib_sum']
                            for s in group) for service in ['postgres', 'pgduck']}))
                result['sampled_ten_minute_write_windows'] = windows
                result['write_window_basis'] = ('Elapsed-time bins while sampled source commits remain below '
                    'the planned total; drain samples excluded. Last bin may be partial on failure.')
            runs.append(result)
    pairs = []
    cases = [run for run in runs if run['phase'] == 'pairs']
    if cases:
        for number in (1, 2, 3):
            group = [run for run in cases if run['round'] == number]
            if len(group) != 2 or {run['enabled'] for run in group} != {False, True}:
                raise ValueError('three complete off/on pairs required')
            off = next(run for run in group if not run['enabled'])
            on = next(run for run in group if run['enabled'])
            paired = dict(round=number, off_status=off['status'], on_status=on['status'])
            if off['status'] == on['status'] == 'passed':
                paired['enabled_reduction_percent'] = {key: 100 * (1 - on['measurement'][key] / off['measurement'][key])
                    for key in ['total_database_and_engine_cpu_seconds', 'post_write_drain_seconds',
                                'maximum_observed_backlog_transactions'] if off['measurement'][key]}
            pairs.append(paired)
    return dict(_retention=dict(kind='compact derived same-runtime qualification summary',
                    raw_archive=archive, detail='Raw logs, samples and exact source captures remain in run artifact storage.'),
                scope='Same-image selective-statistics off/on at 8/second and bounded concurrent-reader soak',
                status='complete' if all(phase['status'] == 'complete' for phase in phases) else 'error',
                runtime=runtime, harness_sha256=harness, phases=phases, runs=runs, paired_results=pairs,
                passing_checks=sum(run['passing_checks'] for run in runs),
                passing_checks_in_completed_fixtures=sum(run['passing_checks'] for run in runs
                    if run['status'] == 'passed'),
                successful_setup_checks_in_failed_cases=sum(run['passing_checks'] for run in runs
                    if run['status'] != 'passed'),
                limits=['Local ARM64, fixed CPU/RAM/no-swap caps, local catalog and narrow scalar mixed workload.',
                        'Three descriptive pairs, not a statistical significance or production-capacity claim.',
                        'Completed CPU includes source writes, maintenance and observers; host/storage CPU is excluded.',
                        'Publication lag and backlog are sampled bounds, not exact row-visibility latency.',
                        'Reader soak is a different workload from the no-reader pairs.'])


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('indexes', nargs='+', type=Path)
    parser.add_argument('--archive-metadata', type=Path)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    archive = json.loads(args.archive_metadata.read_text()) if args.archive_metadata else None
    args.output.write_text(json.dumps(summarize(args.indexes, archive), indent=2) + '\n')
