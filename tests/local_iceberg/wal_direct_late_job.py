#!/usr/bin/env python3
"""Run one pinned late-publication control unattended; write milestones and a final analysis."""
import argparse
import contextlib
from datetime import datetime, timezone
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import threading
import time
import uuid

from wal_direct_selective_repeat import SelectedMaintenance
from benchmark import ROOT

CORE = ['wal_direct_selective_repeat.py', 'wal_direct_maintenance.py', 'wal_direct_sizing.py',
        'wal_direct_compare.py', 'benchmark.py', 'wal_direct.py', 'probe.py']


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline', required=True, type=Path)
    parser.add_argument('--readers', choices=['off', 'on'], default='off')
    parser.add_argument('--smoke', action='store_true')
    parser.add_argument('--engine-memory-mib', type=int, choices=[2048, 3072, 4096])
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    baseline = json.loads(args.baseline.read_text())
    output = args.output or ROOT / '.qualification' / ('late-publication-' +
        datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S') + '-' + uuid.uuid4().hex[:8])
    output.mkdir(parents=True, exist_ok=False)
    started = time.monotonic()
    status = dict(state='preflight', pid=os.getpid(), readers=args.readers,
        started_utc=datetime.now(timezone.utc).isoformat(),
        baseline=str(args.baseline), baseline_sha256=hashlib.sha256(args.baseline.read_bytes()).hexdigest(),
        hard_wall_seconds=4200, smoke=args.smoke)
    engine_bytes = args.engine_memory_mib * 2**20 if args.engine_memory_mib else None
    if engine_bytes:
        status['intervention'] = dict(service='pgduck', memory_max=engine_bytes,
            baseline_memory_max=baseline['measurement']['before']['pgduck']['memory_max'],
            query_budget='unchanged')

    def save():
        temp = output / 'status.tmp'
        temp.write_text(json.dumps(status, indent=2) + '\n')
        temp.replace(output / 'status.json')

    save()
    try:
        if engine_bytes and (args.readers == 'on') != baseline['concurrent_reader']['enabled']:
            raise RuntimeError('memory control must keep reader presence unchanged')
        inputs = {'tests/local_iceberg/' + name for name in CORE}
        inputs.update(['deploy/local/compose.yml', 'deploy/local/limits.compose.yml',
            'deploy/local/sizing.compose.yml', 'experiments/wal_direct/install.sql',
            'experiments/wal_direct/prelock/install.sql'])
        for module in list(sys.modules.values()):
            if getattr(module, '__name__', None) == '__main__':
                continue  # The controller is the declared experiment, not a benchmark dependency.
            name = getattr(module, '__file__', None)
            if name:
                try:
                    key = str(Path(name).resolve().relative_to(ROOT))
                    if key in baseline['files_sha256']:
                        inputs.add(key)
                except ValueError:
                    pass
        for key in sorted(inputs):
            if hashlib.sha256((ROOT / key).read_bytes()).hexdigest() != baseline['files_sha256'][key]:
                raise RuntimeError('baseline executable harness differs: ' + key)
        status['checked_source_inputs'] = sorted(inputs)
        for key, identity in baseline['images'].items():
            reference = os.environ[key]
            actual = json.loads(subprocess.check_output(['docker', 'image', 'inspect', reference],
                                                        text=True, timeout=30))[0]
            if actual['Id'] != identity['id']:
                raise RuntimeError('baseline image differs: ' + key)
        if not baseline.get('statement_snapshot') or not baseline.get('selective_stats'):
            raise RuntimeError('baseline must use both native repairs')
        for key in ('WAL_DIRECT_PRELOCK', 'WAL_DIRECT_SELECTIVE_STATS', 'WAL_DIRECT_STATEMENT_SNAPSHOT'):
            os.environ[key] = '1'
        analyzer_path = ROOT / 'tools/analyze_late_publication.py'
        shutil.copyfile(analyzer_path, output / 'analyze_late_publication.py')
        status['analyzer_sha256'] = hashlib.sha256(analyzer_path.read_bytes()).hexdigest()
        spec = importlib.util.spec_from_file_location('late_analysis', output / 'analyze_late_publication.py')
        analyzer = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(analyzer)
        milestone_lock = threading.Lock()
        overlay = None
        if engine_bytes:
            overlay = (output / 'engine-memory.compose.yml').resolve()
            overlay.write_text('services:\n  pgduck:\n    mem_limit: ' + str(args.engine_memory_mib)
                + 'm\n    memswap_limit: ' + str(args.engine_memory_mib) + 'm\n')

        class Control(SelectedMaintenance):
            last_milestone = 0

            def __init__(self, *values):
                super().__init__(*values)
                if overlay:
                    self.compose += ['-f', str(overlay)]
                    self.evidence['comparison_scope'] = (
                        'Pinned no-reader memory control; only engine container RAM/swap ceiling changes, '
                        'with swap still disabled and internal query memory unchanged.')
                    self.evidence['resource_intervention'] = dict(status['intervention'],
                        overlay=overlay.read_text(),
                        overlay_sha256=hashlib.sha256(overlay.read_bytes()).hexdigest())

            def check(self, label, actual, expected):
                # Adapt the inherited post-run budget assertion, not telemetry or workload.
                # All mutation, recovery and other resource assertions remain intact.
                if engine_bytes and label == 'pgduck uses the requested memory cap':
                    expected = str(engine_bytes)
                return super().check(label, actual, expected)

            def frontier(self):
                elapsed = time.monotonic() - started
                if elapsed > 4200:
                    raise RuntimeError('unattended job hard wall budget expired')
                value = super().frontier()
                with milestone_lock:
                    if elapsed - self.last_milestone >= 600:
                        status.update(elapsed_wall_seconds=elapsed, published=value,
                                      observed_source_commits=len(self.application_xids))
                        save()
                        self.last_milestone = elapsed
                return value

        probe = Control(True, 300 if args.smoke else 28800, args.readers == 'on')
        status.update(state='running', evidence=str(probe.output / 'results.json'))
        save()
        print('Unattended job: ' + str(output), flush=True)
        with (output / 'run.log').open('w') as log, contextlib.redirect_stdout(log), contextlib.redirect_stderr(log):
            code = probe.run()
        evidence = probe.output / 'results.json'
        if (probe.evidence['images'] != baseline['images'] or
                probe.evidence.get('reader_snapshot_native_runtime') != baseline['reader_snapshot_native_runtime'] or
                probe.evidence.get('writer_configuration') != baseline['writer_configuration']):
            raise RuntimeError('observed runtime/configuration differs from baseline')
        for service in ('postgres', 'pgduck'):
            for key in ('memory_max', 'swap_max', 'cpu_max'):
                expected = baseline['measurement']['before'][service][key]
                if engine_bytes and service == 'pgduck' and key == 'memory_max':
                    expected = str(engine_bytes)
                if probe.evidence['measurement']['before'][service][key] != expected:
                    raise RuntimeError('observed resource cap differs: ' + service + '/' + key)
        analysis = analyzer.summarize(evidence)
        (output / 'analysis.json').write_text(json.dumps(analysis, indent=2) + '\n')
        (output / 'analysis.md').write_text(analyzer.markdown(analysis))
        baseline_analysis = analyzer.summarize(args.baseline)
        (output / 'baseline-analysis.json').write_text(json.dumps(baseline_analysis, indent=2) + '\n')
        (output / 'comparison.md').write_text(analyzer.comparison(baseline_analysis, analysis))
        invalid = (probe.evidence['cleanup_returncode'] != 0 or
                   (code and probe.evidence.get('error') != 'mirror failed to drain within its bounded timeout'))
        status.update(state='finished', outcome='invalid' if invalid else ('passed' if code == 0 else 'drain_timeout'),
            elapsed_wall_seconds=time.monotonic()-started, fixture_exit_code=code,
            error=probe.evidence.get('error'), analysis=str(output / 'analysis.md'))
        status.update(published=analysis['last_published'], observed_source_commits=analysis['source_commits'],
                      peak_backlog=analysis['peak_backlog'], comparison=str(output / 'comparison.md'))
        save()
        print('Final summary: ' + str(output / 'analysis.md'), flush=True)
        return 1 if invalid else 0
    except Exception as error:
        status.update(state='finished', outcome='invalid', error=str(error))
        save()
        print('ERROR: ' + str(error), file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main())
