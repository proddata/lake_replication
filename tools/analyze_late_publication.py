#!/usr/bin/env python3
"""Read a complete fixture once and summarize late-run pressure without log polling."""
import argparse
from collections import Counter
from datetime import datetime
import hashlib
import json
from pathlib import Path
import re
import statistics


LOG_TIME = re.compile(r'\|\s+(\d{4}-\d\d-\d\dT\S+)\s')
VACUUM = re.compile(r'Vacuuming iceberg table (\S+) on database \S+ took ([0-9.]+) s')
NATIVE_PROFILE = re.compile(r'lake_native_profile (\{.*\})\s*$')


def capture_postgres_timing(data, logs):
    vacuum = []
    profiles = []
    for line in logs.splitlines():
        # PostgreSQL can repeat a diagnostic function name in a STATEMENT line.
        event = VACUUM.search(line) if re.search(r'\bLOG:\s+Vacuuming iceberg table ', line) else None
        profile = NATIVE_PROFILE.search(line) if re.search(r'\bLOG:\s+lake_native_profile ', line) else None
        if event is None and profile is None:
            continue
        timestamp = LOG_TIME.search(line)
        if timestamp is None:
            raise ValueError('native event has no Compose log timestamp')
        epoch = datetime.fromisoformat(timestamp[1].replace('Z', '+00:00')).timestamp()
        if event:
            vacuum.append(dict(table=event[1], elapsed_seconds=float(event[2]), completed_epoch=epoch))
        if profile:
            profiles.append(dict(json.loads(profile[1]), completed_epoch=epoch))
    data['timed_vacuum_events'] = vacuum
    if 'profile_schedule' in data:
        data['native_profiles'] = profiles


def activity_summary(data, start, stop):
    clock = data.get('write_start_clock')
    if clock is None:
        return None
    activity = [f for f in data.get('file_samples', ()) if start <= f['monotonic_seconds'] - clock['monotonic'] < stop
                and f['observed_source_transactions'] < data['workload']['transactions']]
    if len(activity) < 2:
        return None
    first, last = activity[0], activity[-1]
    elapsed = last['monotonic_seconds'] - first['monotonic_seconds']
    if elapsed <= 0:
        raise ValueError('non-increasing sample timestamps')
    waits = Counter((item['backend_type'], item['wait_event_type'] or 'running/unsampled',
                     item['wait_event'] or '') for f in activity for item in f['activity'])
    vacuum = {}
    for event in data['timed_vacuum_events']:
        if start <= event['completed_epoch'] - clock['epoch'] < stop:
            vacuum.setdefault(event['table'], []).append(event['elapsed_seconds'])
    backlog = [max(0, f['observed_source_transactions'] - f['published_source_transactions']) for f in activity]
    return dict(
        frontier_sampled_seconds=elapsed,
        published_transactions_per_second=(last['published_source_transactions'] -
            first['published_source_transactions']) / elapsed,
        median_backlog=statistics.median(backlog), peak_backlog=max(backlog),
        vacuum_by_table={table: dict(completed=len(times), median_wall_seconds=statistics.median(times),
            max_wall_seconds=max(times)) for table, times in sorted(vacuum.items())},
        wait_observations=[dict(backend_type=key[0], wait_type=key[1], wait_event=key[2], observations=count)
                           for key, count in waits.most_common()])


def profile_windows(data):
    clock = data['write_start_clock']
    schedule = data['profile_schedule']
    profiles = data['native_profiles']
    results = {}
    for window, (start, stop) in schedule['windows'].items():
        batch = [r for r in profiles if r['boundary'].startswith(window + ':')
                 and r['completed_epoch'] - r['wall_seconds'] >= clock['epoch']]
        if len(batch) < 2 or any(r['exit_code'] or r['unfinished_depth'] or r['aborted_calls'] for r in batch):
            raise ValueError('missing or incomplete profiles in ' + window)
        boundaries = [r['boundary'].split(':') for r in batch]
        if len({parts[1] for parts in boundaries}) != len(batch):
            raise ValueError('duplicate profile publication LSNs in ' + window)
        transaction_counts = [int(parts[2]) for parts in boundaries]
        if any(not 1 <= count <= 32 for count in transaction_counts):
            raise ValueError('invalid publication batch size in ' + window)
        transactions = sum(transaction_counts)
        catalog = [s for r in batch for s in r['stages'] if s['name'] == 'catalog_load']
        if not catalog:
            raise ValueError('missing catalog measurements in ' + window)
        profile_offset = schedule['epoch'] - clock['epoch']
        sample_start, sample_stop = start + profile_offset, stop + profile_offset
        activity = activity_summary(data, sample_start, sample_stop)
        if activity is None:
            raise ValueError('missing offered-load frontier samples in ' + window)
        results[window] = dict(
            scheduled_write_phase_seconds=[sample_start, sample_stop],
            first_and_last_profile_commit_write_seconds=[
                min(r['completed_epoch'] for r in batch) - clock['epoch'],
                max(r['completed_epoch'] for r in batch) - clock['epoch']],
            batches=len(batch), transactions=transactions,
            catalog_cpu_seconds_per_transaction=sum(s['backend_cpu_seconds'] for s in catalog) / transactions,
            catalog_wall_seconds_per_transaction=sum(s['wall_seconds'] for s in catalog) / transactions,
            catalog_entries_returned_per_transaction=sum(s['amount'] for s in catalog) / transactions,
            backend_cpu_seconds_per_transaction=sum(r['backend_cpu_seconds'] for r in batch) / transactions,
            **activity)
    return results


def summarize(path, activity_windows=None):
    raw = path.read_bytes()
    data = json.loads(raw)
    measurement = data.get('measurement', {})
    samples = measurement.get('samples', [])
    planned = data.get('workload', {}).get('transactions', 0)
    writing = [s for s in samples if s['observed_application_commits'] < planned]
    files = data.get('file_samples', [])
    clock = data.get('write_start_clock')
    offset = (-clock['monotonic'] if clock else
              samples[0]['elapsed_seconds'] - files[0]['monotonic_seconds'] if samples and files else 0)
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
        profile_windows=profile_windows(data) if 'profile_schedule' in data else None,
        matched_activity={name: activity_summary(data, *bounds) for name, bounds in (activity_windows or {}).items()},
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
    if result['profile_windows']:
        lines.extend(['', '## Short native profile windows', '',
            '| Window | Profiled TX | Catalog CPU µs/TX | Catalog entries returned/TX | Published TX/s | Median/peak backlog |',
            '| --- | ---: | ---: | ---: | ---: | ---: |'])
        for name, window in result['profile_windows'].items():
            lines.append(f"| {name} | {window['transactions']} | {window['catalog_cpu_seconds_per_transaction'] * 1e6:.1f} | "
                         f"{window['catalog_entries_returned_per_transaction']:.2f} | {window['published_transactions_per_second']:.2f} | "
                         f"{window['median_backlog']}/{window['peak_backlog']} |")
        for name, window in result['profile_windows'].items():
            vacuum = ', '.join(f"{table} {event['median_wall_seconds']:.2f}s median ({event['completed']} completed)"
                               for table, event in window['vacuum_by_table'].items()) or 'no completed events observed'
            waits = ', '.join(f"{item['backend_type']} {item['wait_type']} {item['wait_event']} ({item['observations']})".replace('  ', ' ')
                              for item in window['wait_observations'][:5]) or 'no active backend observations'
            lines.extend(['', f"- **{name.capitalize()} vacuum wall time** — {vacuum}.",
                          f"- **{name.capitalize()} sampled activity** — {waits}."])
        lines.extend(['', 'Catalog entries are loader output, including repeated loads. '
                      'Vacuum durations are grouped by completion time and include waits.'])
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
    if candidate['profile_windows']:
        for name, case in candidate['profile_windows'].items():
            control = baseline['matched_activity'].get(name)
            if control is None:
                continue
            lines.extend(['', f"- **{name.capitalize()} throughput and peak backlog** — unprofiled "
                          f"{control['published_transactions_per_second']:.2f} TX/s and {control['peak_backlog']}; "
                          f"profiled {case['published_transactions_per_second']:.2f} TX/s and {case['peak_backlog']}."])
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
