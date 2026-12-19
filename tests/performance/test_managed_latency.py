"""Run fixture imports in isolation to avoid shadowing probe and session modules."""
from pathlib import Path
import subprocess
import sys
import unittest

HERE = Path(__file__).resolve().parents[1] / 'local_iceberg'


class ManagedLatencyTests(unittest.TestCase):
    def test_workload_and_timing(self):
        subprocess.run([sys.executable, '-c', r'''
from argparse import Namespace
from unittest.mock import patch
import os
from managed_latency import Latency, MODES, timed_sql, timing, summarize, publication_metrics

with patch.dict(os.environ, LAKE_MANAGED_NATIVE_ARCHIVE='managed_latency.py'):
    args = Namespace(transactions=48, interval=.125, naptime=5, single_request=False)
    probes = [Latency(mode, args) for mode in MODES]
assert [p.mirror for p in probes] == [False, True, True, True]
assert [p.direct for p in probes] == [False, False, True, True]
for i in range(48):
    statements = {p.transaction_sql(i) for p in probes}
    assert len(statements) == 1
    sql = statements.pop()
    assert sql.count('INSERT INTO') == 2
    assert sql.count('UPDATE ') == sql.count('DELETE FROM') == (2 if i else 0)
    ordinary, single = (timed_sql(sql, flag) for flag in (False, True))
    assert 'transaction_timestamp()' in ordinary and 'COMMIT;SELECT' in ordinary
    assert single.replace(r'\;', ';').replace('clock_timestamp()', 'statement_timestamp()') == ordinary
    assert ';' not in single.replace(r'\;', '')
for invalid in ('SELECT 1', 'BEGIN;COMMIT'):
    try:
        timed_sql(invalid, False)
    except ValueError:
        pass
    else:
        raise AssertionError('transaction drift was accepted')
a = timing(['10|1700000000000000', '1700000000002000'], 3000000, 80000)
b = timing(['11|1700000001000000', '1700000001000600'], 4000000, 0)
assert a == dict(xid=10, client_ms=3, backend_window_ms=2, outside_window_ms=1, start_lag_ms=.08)
assert summarize([a, b])['outside_window_ms']['median'] == 2.2
publication = publication_metrics([
    dict(offered=1, published=0, received_monotonic_seconds=2),
    dict(offered=2, published=3, received_monotonic_seconds=4),
    dict(offered=3, published=3, received_monotonic_seconds=8),
], [1, 3, 5])
assert publication['sampled_peak_backlog'] == 1
assert publication['observed_publication_upper_bound_seconds']['median'] == 3
try:
    publication_metrics([], [1])
except RuntimeError:
    pass
else:
    raise AssertionError('missing observations were accepted')
for rows in (['10|123', '122'], ['10|123'], ['10|123', '124', '125']):
    try:
        timing(rows, 100, 0)
    except ValueError:
        pass
    else:
        raise AssertionError('invalid timing sample was accepted')
'''], cwd=HERE, check=True)

    def test_refuses_missing_mode(self):
        result = subprocess.run([sys.executable, 'managed_latency.py', '--order', 'application',
                                 'journaled', 'ordered', 'ordered'], cwd=HERE, text=True, capture_output=True)
        self.assertEqual(result.returncode, 2)
        self.assertIn('each mode exactly once', result.stderr)
