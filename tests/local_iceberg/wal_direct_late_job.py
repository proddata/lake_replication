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
IMAGE_KEYS = ('PUSH_PG_LAKE_IMAGE', 'PUSH_STORAGE_IMAGE', 'PUSH_STORAGE_INIT_IMAGE')


def inspect_image(reference):
    return json.loads(subprocess.check_output(['docker', 'image', 'inspect', reference],
                                              text=True, timeout=30))[0]


def profile_schedule(smoke):
    return {'early': (4, 14), 'late': (20, 30)} if smoke else {
        'early': (540, 660), 'late': (2940, 3060)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--baseline', type=Path)
    mode.add_argument('--fresh-control', action='store_true',
                      help='capture a new unprofiled 3 GiB baseline with its own provenance')
    parser.add_argument('--readers', choices=['off', 'on'], default='off')
    parser.add_argument('--smoke', action='store_true')
    parser.add_argument('--engine-memory-mib', type=int, choices=[2048, 3072, 4096])
    parser.add_argument('--profile-image')
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    if args.fresh_control and (args.profile_image or args.readers != 'off' or args.engine_memory_mib != 3072):
        parser.error('--fresh-control requires readers off, --engine-memory-mib 3072 and no --profile-image')
    baseline_raw = args.baseline.read_bytes() if args.baseline else None
    baseline = json.loads(baseline_raw) if baseline_raw is not None else None
    transactions = 300 if args.smoke else 28800
    output = args.output or ROOT / '.qualification' / ('late-publication-' +
        datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S') + '-' + uuid.uuid4().hex[:8])
    output.mkdir(parents=True, exist_ok=False)
    started = time.monotonic()
    status = dict(state='preflight', pid=os.getpid(), readers=args.readers,
        started_utc=datetime.now(timezone.utc).isoformat(),
        baseline=str(args.baseline) if args.baseline else None,
        baseline_sha256=hashlib.sha256(baseline_raw).hexdigest() if baseline_raw else None,
        hard_wall_seconds=4200, smoke=args.smoke)
    engine_bytes = args.engine_memory_mib * 2**20 if args.engine_memory_mib else None
    if engine_bytes:
        status['intervention'] = dict(service='pgduck', memory_max=engine_bytes,
            baseline_memory_max=baseline['measurement']['before']['pgduck']['memory_max'] if baseline else None,
            query_budget='unchanged')

    def save():
        temp = output / 'status.tmp'
        temp.write_text(json.dumps(status, indent=2) + '\n')
        temp.replace(output / 'status.json')

    save()
    try:
        if args.profile_image and not args.smoke and baseline['workload']['transactions'] != transactions:
            raise RuntimeError('full profile requires a full-workload baseline')
        if args.profile_image and engine_bytes and str(engine_bytes) != baseline['measurement']['before']['pgduck']['memory_max']:
            raise RuntimeError('profile and baseline must use the same engine memory cap')
        if baseline and engine_bytes and (args.readers == 'on') != baseline['concurrent_reader']['enabled']:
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
                    if baseline is None or key in baseline['files_sha256']:
                        inputs.add(key)
                except ValueError:
                    pass
        baseline_hashes = baseline.get('late_publication_inputs', baseline['files_sha256']) if baseline else {}
        if baseline and 'late_publication_inputs' in baseline:
            inputs.update(baseline_hashes)
        if baseline is None:
            inputs.update(['tests/push_capture/probe.py', 'deploy/install/worker-grants.sql',
                'deploy/local/pgduck-limits.sql', 'deploy/push/pgduck.sql'])
            inputs.update(str(path.relative_to(ROOT)) for directory in ('deploy/push/destination-init', 'deploy/push/policies')
                          for path in (ROOT / directory).rglob('*') if path.is_file())
        input_hashes = {key: hashlib.sha256((ROOT / key).read_bytes()).hexdigest() for key in sorted(inputs)}
        for key, digest in input_hashes.items():
            if baseline and digest != baseline_hashes.get(key):
                raise RuntimeError('baseline executable harness differs: ' + key)
        status['checked_source_inputs'] = sorted(inputs)
        base_layers = None
        expected_images = {}
        for key in IMAGE_KEYS:
            reference = os.environ[key]
            actual = inspect_image(reference)
            expected_images[key] = dict(reference=reference, id=actual['Id'],
                architecture=actual['Architecture'], digests=actual.get('RepoDigests', []))
            if baseline and expected_images[key] != baseline['images'][key]:
                raise RuntimeError('baseline image differs: ' + key)
            if key == 'PUSH_PG_LAKE_IMAGE':
                base_layers = actual['RootFS']['Layers']
        if args.profile_image:
            child = inspect_image(args.profile_image)
            if not base_layers or child['RootFS']['Layers'][:len(base_layers)] != base_layers:
                raise RuntimeError('profile image must derive from the pinned baseline image')
            os.environ['PUSH_PG_LAKE_IMAGE'] = args.profile_image
            expected_images['PUSH_PG_LAKE_IMAGE'] = dict(reference=args.profile_image, id=child['Id'],
                architecture=child['Architecture'], digests=child.get('RepoDigests', []))
        if baseline and (not baseline.get('statement_snapshot') or not baseline.get('selective_stats')):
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

            def resources(self):
                result = super().resources()
                measurement = self.evidence.get('measurement', {})
                if measurement.get('status') == 'running' and 'before' not in measurement:
                    self.evidence['write_start_clock'] = dict(epoch=time.time(), monotonic=time.monotonic())
                return result

            def __init__(self, *values):
                super().__init__(*values)
                self.evidence['late_publication_inputs'] = input_hashes
                if overlay:
                    self.compose += ['-f', str(overlay)]
                    self.evidence['comparison_scope'] = (
                        'Fresh unprofiled no-reader 3 GiB control with independently captured provenance.'
                        if args.fresh_control else 'Pinned offered-load control with fixed engine query budget.')
                    self.evidence['resource_intervention'] = dict(status['intervention'],
                        overlay=overlay.read_text(),
                        overlay_sha256=hashlib.sha256(overlay.read_bytes()).hexdigest())

            def provenance(self):
                vendor_path = ROOT / 'vendor/pg_lake'
                root = self.command(['git', '-C', str(vendor_path), 'rev-parse', '--show-toplevel']).stdout.strip()
                if Path(root).resolve() != vendor_path.resolve():
                    raise RuntimeError('initialize vendor/pg_lake before capturing benchmark provenance')
                super().provenance()
                actual = self.evidence['files_sha256']
                for key in input_hashes.keys() - actual.keys():
                    actual[key] = hashlib.sha256((ROOT / key).read_bytes()).hexdigest()
                if any(actual.get(key) != digest for key, digest in input_hashes.items()):
                    raise RuntimeError('captured executable harness differs from preflight')

            def check(self, label, actual, expected):
                # Adapt the inherited post-run budget assertion, not telemetry or workload.
                # All mutation, recovery and other resource assertions remain intact.
                if engine_bytes and label == 'pgduck uses the requested memory cap':
                    expected = str(engine_bytes)
                return super().check(label, actual, expected)

            def start_subscription(self):
                if args.profile_image:
                    self.evidence['stage_profile_runtime'] = json.loads(self.command([
                        'docker', 'run', '--rm', '--entrypoint', 'cat', child['Id'],
                        '/usr/share/pg_lake/lake-direct-stage-profile.json']).stdout)
                    schedule = profile_schedule(args.smoke)
                    early, late = schedule['early'], schedule['late']
                    anchor = time.time()
                    self.evidence['profile_schedule'] = dict(epoch=anchor, windows=schedule)
                    self.sql(f"""
                      CREATE FUNCTION lake_direct.stage_profile(integer) RETURNS void
                        AS '$libdir/pg_lake_engine','lake_direct_stage_profile' LANGUAGE C STRICT;
                      REVOKE ALL ON FUNCTION lake_direct.stage_profile(integer) FROM PUBLIC;
                      ALTER FUNCTION lake_direct.publish(pg_lsn,pg_lsn,pg_lsn,jsonb,bigint)
                        RENAME TO profile_original_publish;
                      CREATE FUNCTION lake_direct.publish(p_previous pg_lsn,p_commit pg_lsn,
                        p_end pg_lsn,p_changes jsonb,p_transactions bigint DEFAULT 1)
                        RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,lake_direct AS $$
                      DECLARE elapsed double precision := extract(epoch FROM clock_timestamp()) - {anchor};
                              sample text;
                      BEGIN
                        sample := CASE
                          WHEN elapsed >= {early[0]} AND elapsed < {early[1]} THEN 'early'
                          WHEN elapsed >= {late[0]} AND elapsed < {late[1]} THEN 'late'
                        END;
                        IF sample IS NOT NULL THEN
                          PERFORM set_config('lake_direct.profile_boundary',
                            concat_ws(':',sample,p_end,p_transactions),true);
                          PERFORM lake_direct.stage_profile(3);
                        END IF;
                        RETURN lake_direct.profile_original_publish(p_previous,p_commit,p_end,p_changes,p_transactions);
                      END $$;
                      REVOKE ALL ON FUNCTION lake_direct.publish(pg_lsn,pg_lsn,pg_lsn,jsonb,bigint) FROM PUBLIC;
                    """)
                super().start_subscription()

            def collect_maintenance(self):
                super().collect_maintenance()
                logs = self.command(self.compose + ['logs', '--no-color', '--timestamps', 'postgres']).stdout
                analyzer.capture_postgres_timing(self.evidence, logs)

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

        probe = Control(True, transactions, args.readers == 'on')
        status.update(state='running', evidence=str(probe.output / 'results.json'))
        save()
        print('Unattended job: ' + str(output), flush=True)
        with (output / 'run.log').open('w') as log, contextlib.redirect_stdout(log), contextlib.redirect_stderr(log):
            code = probe.run()
        evidence = probe.output / 'results.json'
        if 'maintenance_diagnostic_error' in probe.evidence:
            raise RuntimeError(probe.evidence['maintenance_diagnostic_error'])
        if probe.evidence['images'] != expected_images:
            raise RuntimeError('observed images differ from preflight')
        if baseline and any(probe.evidence.get(key) != baseline[key] for key in (
                'reader_snapshot_native_runtime', 'writer_configuration', 'native_autovacuum_naptime_seconds')):
            raise RuntimeError('observed runtime/configuration differs from baseline')
        if not probe.evidence.get('statement_snapshot') or not probe.evidence.get('selective_stats'):
            raise RuntimeError('observed runtime must use both native repairs')
        for service in ('postgres', 'pgduck'):
            for key in ('memory_max', 'swap_max', 'cpu_max'):
                expected = (baseline['measurement']['before'][service][key] if baseline else {
                    'memory_max': str(512 * 2**20), 'swap_max': '0', 'cpu_max': '100000 100000',
                }[key])
                if engine_bytes and service == 'pgduck' and key == 'memory_max':
                    expected = str(engine_bytes)
                if probe.evidence['measurement']['before'][service][key] != expected:
                    raise RuntimeError('observed resource cap differs: ' + service + '/' + key)
        analysis = analyzer.summarize(evidence)
        if args.profile_image:
            summaries = analysis['profile_windows']
            (output / 'profile-summary.json').write_text(json.dumps(summaries, indent=2) + '\n')
        (output / 'analysis.json').write_text(json.dumps(analysis, indent=2) + '\n')
        (output / 'analysis.md').write_text(analyzer.markdown(analysis))
        if args.baseline:
            bounds = {name: window['scheduled_write_phase_seconds']
                      for name, window in (analysis['profile_windows'] or {}).items()}
            baseline_analysis = analyzer.summarize(args.baseline, activity_windows=bounds)
            (output / 'baseline-analysis.json').write_text(json.dumps(baseline_analysis, indent=2) + '\n')
            (output / 'comparison.md').write_text(analyzer.comparison(baseline_analysis, analysis))
            status['comparison'] = str(output / 'comparison.md')
        invalid = (probe.evidence['cleanup_returncode'] != 0 or
                   (code and probe.evidence.get('error') != 'mirror failed to drain within its bounded timeout'))
        status.update(state='finished', outcome='invalid' if invalid else ('passed' if code == 0 else 'drain_timeout'),
            elapsed_wall_seconds=time.monotonic()-started, fixture_exit_code=code,
            error=probe.evidence.get('error'), analysis=str(output / 'analysis.md'))
        status.update(published=analysis['last_published'], observed_source_commits=analysis['source_commits'],
                      peak_backlog=analysis['peak_backlog'])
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
