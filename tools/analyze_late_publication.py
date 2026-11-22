#!/usr/bin/env python3
"""Read a complete fixture once and summarize late-run pressure without log polling."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import statistics


def summarize(path):
    raw = path.read_bytes()
    data = json.loads(raw)
    measurement = data.get('measurement', {})
    samples = measurement.get('samples', [])
    planned = data.get('workload', {}).get('transactions', 0)
    writing = [s for s in samples if s['observed_application_commits'] < planned]
    files = data.get('file_samples', [])
    offset = samples[0]['elapsed_seconds'] - files[0]['monotonic_seconds'] if samples and files else 0
    windows = []
    for start in range(0, int(max([s['elapsed_seconds'] for s in writing] + [0]) // 600 + 1) * 600, 600):
        group = [s for s in writing if start <= s['elapsed_seconds'] < start + 600]
        if len(group) < 2:
            continue
        first, last = group[0], group[-1]
        elapsed = last['elapsed_seconds'] - first['elapsed_seconds']
        published = last['published_application_commits'] - first['published_application_commits']
        activity = [f for f in files if start <= f['monotonic_seconds'] + offset < start + 600]
        waits = Counter((a['backend_type'], a['wait_event_type'] or 'running/unsampled', a['wait_event'] or '')
                        for f in activity for a in f['activity'])
        resource = {}
        for service in ('postgres', 'pgduck'):
            a, b = first['services'][service], last['services'][service]
            resource[service] = dict(
                mean_cpu_cores=(b['cpu_usec'] - a['cpu_usec']) / 1e6 / elapsed,
                peak_process_pss_mib=max(s['services'][service]['process_pss_kib_sum'] for s in group) / 1024,
                peak_file_cache_mib=max(s['services'][service]['memory_stat']['file'] for s in group) / 2**20,
                memory_max_events_delta=b['memory_events']['max'] - a['memory_events']['max'],
                oom_kill_delta=b['memory_events']['oom_kill'] - a['memory_events']['oom_kill'])
        windows.append(dict(minutes=[start // 60, start // 60 + 10], samples=len(group),
            sampled_interval_seconds=elapsed, published_transactions_per_second=published / elapsed,
            median_backlog=statistics.median(max(0, s['observed_application_commits']
                - s['published_application_commits']) for s in group),
            peak_backlog=max(s['observed_application_commits'] - s['published_application_commits'] for s in group),
            resources=resource,
            peak_observed_files=max([sum(f['files'].values()) for f in activity] + [0]),
            wait_observations=[dict(backend_type=key[0], wait_type=key[1], wait_event=key[2], observations=count)
                               for key, count in waits.most_common(8)]))
    return dict(scope=__doc__, source_path=str(path), source_sha256=hashlib.sha256(raw).hexdigest(),
        status=data['status'], error=data.get('error'), cleanup_returncode=data['cleanup_returncode'],
        images=data['images'], readers=data.get('concurrent_reader', {}).get('enabled', False),
        offered_transactions_per_second=data.get('offered_transactions_per_second'),
        source_commits=measurement.get('application_commits'), windows=windows,
        resource_intervention=data.get('resource_intervention'),
        configured_caps={service: {key: measurement['before'][service][key]
            for key in ['memory_max', 'swap_max', 'cpu_max']} for service in measurement.get('before', {})},
        last_published=files[-1]['published_source_transactions'] if files else None,
        peak_backlog=max([s['observed_application_commits']-s['published_application_commits'] for s in samples]+[0]),
        limits=['Window deltas describe observed partial intervals, not completed-workload CPU totals.',
                'Mean CPU below quota does not exclude bursts or throttling; those counters were not collected.',
                'memory.events max counts limit/reclaim pressure, not OOM kills.',
                'Activity snapshots are approximate wait observations, not CPU attribution; time alignment is approximate.',
                'Drain excluded; partial final windows retain their sampled duration.'])


def markdown(result):
    lines = ['# Late publication analysis', '',
             f"Fixture outcome: {result['status']}; readers: {result['readers']}; "
             f"source commits: {result['source_commits']}.", '',
             '| Minutes | Sampled seconds | Published TX/s | Median/peak backlog | PG/engine CPU cores | Engine PSS MiB | Engine memory-max events |',
             '| --- | ---: | ---: | ---: | ---: | ---: | ---: |']
    for window in result['windows']:
        pg, engine = window['resources']['postgres'], window['resources']['pgduck']
        lines.append(f"| {window['minutes'][0]}–{window['minutes'][1]} | {window['sampled_interval_seconds']:.1f} | "
            f"{window['published_transactions_per_second']:.2f} | {window['median_backlog']}/{window['peak_backlog']} | "
            f"{pg['mean_cpu_cores']:.2f}/{engine['mean_cpu_cores']:.2f} | "
            f"{engine['peak_process_pss_mib']:.1f} | {engine['memory_max_events_delta']} |")
    lines.extend(['', *['- ' + limit for limit in result['limits']], ''])
    return '\n'.join(lines)


def comparison(baseline, candidate):
    lines = ['# Late-publication control comparison', '',
        f"Baseline: {baseline['status']}; control: {candidate['status']}. "
        f"Final published: {baseline['last_published']} / {candidate['last_published']}.",
        f"Engine memory caps, bytes: {baseline['configured_caps']['pgduck']['memory_max']} / "
        f"{candidate['configured_caps']['pgduck']['memory_max']}.", '',
        '| Minutes | Baseline/control TX/s | Baseline/control peak queue | Baseline/control engine memory-max events |',
        '| --- | ---: | ---: | ---: |']
    for a, b in zip(baseline['windows'], candidate['windows']):
        if a['minutes'] != b['minutes']:
            raise ValueError('unaligned analysis windows')
        lines.append(f"| {a['minutes'][0]}–{a['minutes'][1]} | "
            f"{a['published_transactions_per_second']:.2f} / {b['published_transactions_per_second']:.2f} | "
            f"{a['peak_backlog']} / {b['peak_backlog']} | "
            f"{a['resources']['pgduck']['memory_max_events_delta']} / "
            f"{b['resources']['pgduck']['memory_max_events_delta']} |")
    return '\n'.join(lines + ['', 'Observed intervals only; partial windows are diagnostic. '
        'Memory-limit events are pressure signals, not causal proof. See individual analyses for durations and limits.', ''])


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('result', type=Path)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    result = summarize(args.result)
    args.output.write_text(json.dumps(result, indent=2) + '\n')
    args.output.with_suffix('.md').write_text(markdown(result))
