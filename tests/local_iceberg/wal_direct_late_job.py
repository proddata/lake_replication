#!/usr/bin/env python3
"""Run one pinned late-publication control unattended; write milestones and a final analysis."""
import argparse
import contextlib
from datetime import datetime, timezone
import hashlib
import importlib.util
import json
import os
import re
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
    parser.add_argument('--profile-image')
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
        base_layers = None
        for key, identity in baseline['images'].items():
            reference = os.environ[key]
            actual = json.loads(subprocess.check_output(['docker', 'image', 'inspect', reference],
                                                        text=True, timeout=30))[0]
            if actual['Id'] != identity['id']:
                raise RuntimeError('baseline image differs: ' + key)
            if key == 'PUSH_PG_LAKE_IMAGE':
                base_layers = actual['RootFS']['Layers']
        if args.profile_image:
            child = json.loads(subprocess.check_output(
                ['docker', 'image', 'inspect', args.profile_image], text=True, timeout=30))[0]
            if not base_layers or child['RootFS']['Layers'][:len(base_layers)] != base_layers:
                raise RuntimeError('profile image must derive from the pinned baseline image')
            os.environ['PUSH_PG_LAKE_IMAGE'] = args.profile_image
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

            def start_subscription(self):
                if args.profile_image:
                    self.evidence['stage_profile_runtime'] = json.loads(self.command([
                        'docker', 'run', '--rm', '--entrypoint', 'cat', child['Id'],
                        '/usr/share/pg_lake/lake-direct-stage-profile.json']).stdout)
                    early, late, width = (4, 20, 10) if args.smoke else (540, 2940, 120)
                    self.sql(f"""
                      CREATE FUNCTION lake_direct.stage_profile(integer) RETURNS void
                        AS '$libdir/pg_lake_engine','lake_direct_stage_profile' LANGUAGE C STRICT;
                      REVOKE ALL ON FUNCTION lake_direct.stage_profile(integer) FROM PUBLIC;
                      ALTER FUNCTION lake_direct.publish(pg_lsn,pg_lsn,pg_lsn,jsonb,bigint)
                        RENAME TO profile_original_publish;
                      CREATE FUNCTION lake_direct.publish(p_previous pg_lsn,p_commit pg_lsn,
                        p_end pg_lsn,p_changes jsonb,p_transactions bigint DEFAULT 1)
                        RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,lake_direct AS $$
                      DECLARE elapsed double precision := extract(epoch FROM clock_timestamp()) - {time.time()};
                              sample text;
                      BEGIN
                        sample := CASE
                          WHEN elapsed >= {early} AND elapsed < {early + width} THEN 'early'
                          WHEN elapsed >= {late} AND elapsed < {late + width} THEN 'late'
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
                if args.profile_image:
                    logs = self.command(self.compose + ['logs', '--no-color', 'postgres']).stdout
                    self.evidence['native_profiles'] = [
                        json.loads(record) for record in re.findall(r'lake_native_profile (\{[^\n]+\})', logs)]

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
        expected_images = dict(baseline['images'])
        if args.profile_image:
            actual_image = probe.evidence['images']['PUSH_PG_LAKE_IMAGE']
            if actual_image['id'] != child['Id']:
                raise RuntimeError('observed profile image differs')
            expected_images['PUSH_PG_LAKE_IMAGE'] = actual_image
        if (probe.evidence['images'] != expected_images or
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
        if args.profile_image:
            records = probe.evidence['native_profiles']
            summaries = {}
            for window in ('early', 'late'):
                batch = [r for r in records if r['boundary'].startswith(window + ':')]
                if len(batch) < 2 or any(r['exit_code'] or r['unfinished_depth'] or r['aborted_calls'] for r in batch):
                    raise RuntimeError('missing or incomplete profiles in ' + window)
                boundaries = {r['boundary'] for r in batch}
                if len(boundaries) != len(batch):
                    raise RuntimeError('duplicate profile boundaries in ' + window)
                transactions = sum(int(r['boundary'].rsplit(':', 1)[1]) for r in batch)
                catalog = [s for r in batch for s in r['stages'] if s['name'] == 'catalog_load']
                if not catalog or transactions <= 0:
                    raise RuntimeError('missing catalog measurements in ' + window)
                summaries[window] = dict(
                    batches=len(batch), transactions=transactions,
                    catalog_cpu_seconds_per_transaction=sum(s['backend_cpu_seconds'] for s in catalog) / transactions,
                    catalog_wall_seconds_per_transaction=sum(s['wall_seconds'] for s in catalog) / transactions,
                    catalog_entries_per_transaction=sum(s['amount'] for s in catalog) / transactions,
                    backend_cpu_seconds_per_transaction=sum(r['backend_cpu_seconds'] for r in batch) / transactions)
            (output / 'profile-summary.json').write_text(json.dumps(summaries, indent=2) + '\n')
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
