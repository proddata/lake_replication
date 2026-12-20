"""Summarize matched private idle and compaction-overlap replay evidence."""
import argparse
import json
from pathlib import Path


def identity(run):
    settings = ('publication_strategy', 'publication_bounds', 'aged_batches', 'stage_counters',
                'archive_sha256', 'source_commit', 'images', 'stage_runtime', 'workload')
    resources = run['measurement']['resources_before']
    return ([run[key] for key in settings], run['measurement']['files_before']['current_files'],
            {service: [resource[key] for key in ('cpu.max', 'memory.max', 'memory.swap.max')]
             for service, resource in resources.items()})


def summarize(run):
    measurement = run['measurement']
    profile = measurement['profile']
    return dict(project=run['project'], arm=run['arm'], stage_counters=run['stage_counters'],
                wall_s=profile['wall_seconds'], backend_cpu_s=profile['backend_cpu_seconds'],
                stages=profile['stages'], class_101_wait_observed=measurement.get('class_101_wait_observed'),
                deadlock_retries=run['deadlock_retries'], files_after=measurement['files_after']['current_files'],
                vacuum_observed_s=measurement.get('vacuum_observed_seconds'))


def compare(idle, overlap):
    if [run['arm'] for run in (idle, overlap)] != ['idle', 'overlap']:
        raise ValueError('expected idle followed by overlap results')
    for run in (idle, overlap):
        if run['status'] != 'passed' or run['cleanup_returncode'] or not all(c['passed'] for c in run['checks']):
            raise ValueError(f"failed run {run['project']}")
    if idle['project'] == overlap['project'] or identity(idle) != identity(overlap):
        raise ValueError('expected separate fixtures with matching source, runtime, age, caps and starting files')
    return [summarize(idle), summarize(overlap)]


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('idle', type=Path)
    parser.add_argument('overlap', type=Path)
    args = parser.parse_args()
    print(json.dumps(compare(json.loads(args.idle.read_text()), json.loads(args.overlap.read_text())),
                     indent=2, allow_nan=False))
