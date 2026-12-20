#!/usr/bin/env python3
"""Combine the original failed reader soak with separate snapshot-fix qualification."""
import argparse
import hashlib
import importlib.util
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
spec = importlib.util.spec_from_file_location('repeat_summary',
    ROOT / 'experiments/wal_direct/selective_stats/summarize_repeat.py')
repeat_summary = importlib.util.module_from_spec(spec)
spec.loader.exec_module(repeat_summary)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def summarize(manifest):
    original = repeat_summary.summarize([ROOT / name for name in manifest['original_indexes']])
    original.pop('_retention')
    fixed = None
    if manifest.get('fixed_soak_index'):
        fixed = repeat_summary.summarize([ROOT / manifest['fixed_soak_index']])
        fixed.pop('_retention')
    runtimes = {}

    def compact(entry):
        path = ROOT / entry['path']
        data = json.loads(path.read_text())
        if data['status'] != 'passed' or data['cleanup_returncode'] != 0:
            raise ValueError('unaccepted diagnostic/regression: ' + str(path))
        if not all(check['passed'] for check in data['checks']):
            raise ValueError('failed assertion in accepted fixture')
        native = data.get('reader_snapshot_native_runtime') or data.get('reader_snapshot_runtime', {}).get('marker')
        image = data['images']['PUSH_PG_LAKE_IMAGE']
        runtime = dict(images=data['images'], read_snapshot=native)
        key = image['id']
        if key in runtimes and runtimes[key] != runtime:
            raise ValueError('image identity/marker changed between fixtures')
        runtimes[key] = runtime
        actual = data.get('reader_snapshot_runtime', {}).get('table_so_sha256')
        if native and actual and actual != native['library_after_sha256']:
            raise ValueError('actual library does not match snapshot marker')
        result = dict(label=entry['label'], raw_result_path=entry['path'], raw_result_sha256=sha(path),
            status=data['status'], cleanup_returncode=data['cleanup_returncode'],
            checks=len(data['checks']), runtime=key, source_commit=data['source_commit'],
            tracked_worktree_diff_sha256=data['tracked_worktree_diff_sha256'],
            statement_snapshot=data.get('statement_snapshot'),
            statement_snapshot_observed=data.get('statement_snapshot_observed'),
            actual_table_so_sha256=actual)
        if 'reader_outcomes' in data:
            result.update(reader_invariant_passed=data['reader_invariant_passed'],
                isolation=data['isolation'], query_mode=data.get('query_mode', 'alternate'),
                reader_outcomes=data['reader_outcomes'], writer_commits=data['writer_commits'],
                elapsed_seconds=data['elapsed_seconds'], writer_errors=data['writer_errors'],
                diagnostic_source_sha256=data['files_sha256']['tests/local_iceberg/wal_direct_reader_snapshot.py'])
            if 'expect_consistent' in entry and data['reader_invariant_passed'] != entry['expect_consistent']:
                raise ValueError('diagnostic did not reproduce its expected outcome: ' + entry['label'])
        return result

    diagnostics = [compact(entry) for entry in manifest['diagnostics']]
    regressions = [compact(entry) for entry in manifest['regressions']]
    return dict(_retention=dict(kind='compact derived qualification; original failure retained',
                    raw_archive=manifest.get('raw_archive'),
                    detail='Original plans, sampling timelines, logs and exact input sources remain in the raw archive.'),
                scope='Repeated statistics projection and separate native statement-snapshot repair',
                original_qualification=original,
                read_snapshot_experiment=dict(runtime_variants=runtimes, diagnostics=diagnostics,
                    regressions=regressions, regression_checks=sum(r['checks'] for r in regressions),
                    corrected_soak=fixed),
                limits=['The v16 reader soak failed and never completed final source/mirror row verification.',
                        'The read-only snapshot repair is a separate opt-in v17 native runtime, not the original performance control.',
                        'Three v16 pairs support a bounded completion advantage; failed controls have no completed CPU comparison.',
                        'Diagnostic fixtures may finish successfully while reproducing a bad reader; reader_invariant_passed is explicit.',
                        'No packaged/release prerequisite or managed subscription API is changed.',
                        'Local ARM64 scalar tables and local catalog; broader schemas, contention and deployment recovery remain open.'])


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('manifest', type=Path)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    args.output.write_text(json.dumps(summarize(json.loads(args.manifest.read_text())), indent=2) + '\n')
