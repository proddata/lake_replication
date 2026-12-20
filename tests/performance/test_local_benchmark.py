from pathlib import Path
import subprocess
import sys
import unittest


class LocalBenchmarkTests(unittest.TestCase):
    def test_drain_failure_keeps_completed_application_metrics(self):
        fixture_dir = Path(__file__).resolve().parents[1] / 'local_iceberg'
        subprocess.run([sys.executable, '-c', '''
from math import isclose
from types import SimpleNamespace
from unittest.mock import Mock, patch

import benchmark

probe = benchmark.LocalBenchmark(False, 2, 1, 0)
probe.setup = lambda **kwargs: None
probe.database = lambda: {}
probe.resources = lambda: {}
probe.frontier = lambda: 0
probe.sql = lambda *args, **kwargs: SimpleNamespace(returncode=0, stdout='{}')

clock = SimpleNamespace(monotonic=Mock(side_effect=[0, 0, .01, .01, .02, .04, .04, 1, 1, 92]))
with (patch.object(benchmark, 'Session') as session,
      patch.object(benchmark, 'ObjectTrace'),
      patch.object(benchmark, 'time', clock)):
    session.return_value.query.side_effect = [['1'], ['2']]
    try:
        probe.exercise()
    except RuntimeError as error:
        assert str(error) == 'mirror failed to drain within its bounded timeout', error
    else:
        raise AssertionError('expected the drain to fail')

report = probe.evidence['measurement']
assert report['status'] == 'error'
assert report['application_commits'] == 2
assert report['application_transactions_per_second'] == 2
assert report['write_phase_seconds'] == 1
assert isclose(report['application_commit_median_seconds'], .015)
assert isclose(report['application_commit_max_seconds'], .02)
assert 'total_database_and_engine_cpu_seconds' not in report
'''], cwd=fixture_dir, check=True)
