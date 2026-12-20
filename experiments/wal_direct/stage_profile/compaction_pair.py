"""Compare two pairs of successful fixed replays in reverse order."""
import argparse
import hashlib
import json
import math
from itertools import accumulate
from pathlib import Path

from catalog_cost import summarize


def files(snapshot):
    return sum(row['files'] for row in snapshot['current_files'])


def compare(paths):
    results = []
    reference = None
    for path, compact in zip(paths, (False, True, True, False), strict=True):
        raw = path.read_bytes()
        data = json.loads(raw)
        if (data['status'] != 'passed' or data['cleanup_returncode'] != 0
                or data['compact'] is not compact or not all(c['passed'] for c in data['checks'])):
            raise ValueError(f'failed or misordered arm {path}')
        trial = data['intervention']
        windows = data['windows']
        replay = [w for w in windows if w['phase'] == 'replay']
        # The original fixture always replayed two batches.
        count = data.get('replay_windows', 2)
        if type(count) is not int or not 2 <= count <= 32:
            raise ValueError(f'invalid replay length in {path}')
        phases = ['growth'] * data['growth_windows'] + ['replay'] * count
        if [w['phase'] for w in windows] != phases or any(w['source_transactions'] != 32 for w in windows):
            raise ValueError(f'unexpected replay in {path}')
        before, after = files(trial['before']), files(trial['after'])
        if (compact and after >= before) or (not compact and after != before):
            raise ValueError(f'unexpected file count after intervention in {path}')
        identity = [data[k] for k in ('images', 'pg_lake_revision', 'workload', 'writer_configuration',
                                      'growth_windows', 'stage_runtime', 'selective_stats', 'statement_snapshot')]
        identity.append(trial['before']['current_files'])
        identity.append(count)
        for window in windows:
            identity.append([(service, r['cpu_max'], r['memory_max'], r['swap_max'])
                             for service, r in sorted(window['resources_before'].items())])
        if reference is None:
            reference = identity
        if identity != reference:
            raise ValueError(f'nonmatching initial files, workload or runtime in {path}')
        metrics = summarize([(w['source_transactions'], w['native_stages']) for w in replay])
        durations = [w['worker_wall_seconds'] for w in replay]
        if any(not math.isfinite(t) or t < 0 for t in [trial['elapsed_seconds'], *durations]):
            raise ValueError(f'invalid timing in {path}')
        metrics['cumulative_worker_and_vacuum_s'] = list(accumulate(durations, initial=trial['elapsed_seconds']))[1:]
        metrics.update(project=data['project'], sha256=hashlib.sha256(raw).hexdigest(),
                       compact=compact, files_before=files(trial['before']), files_after=files(trial['after']),
                       files_final=files(replay[-1]['files_after']), intervention_s=trial['elapsed_seconds'],
                       worker_s=sum(w['worker_wall_seconds'] for w in replay),
                       replay_cpu_s=sum(sum(w['cpu_seconds'].values()) for w in replay),
                       replay_requests=sum(c['requests'] for w in replay for c in w['objects'].values()),
                       all_requests=sum(c['requests'] for c in data['object_trace']['categories'].values()))
        results.append(metrics)
    if len({m['project'] for m in results}) != 4:
        raise ValueError('expected four independent projects')
    for control, candidate in ((results[0], results[1]), (results[3], results[2])):
        # Positive means the worker time saved covers the full vacuum cost.
        candidate['paired_control'] = control['project']
        candidate['cumulative_net_savings_s'] = [
            a - b for a, b in zip(control['cumulative_worker_and_vacuum_s'],
                                 candidate['cumulative_worker_and_vacuum_s'], strict=True)]
    return results


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('paths', nargs=4, type=Path, help='results.json in control, compact, compact, control order')
    print(json.dumps(compare(parser.parse_args().paths), indent=2, allow_nan=False))
