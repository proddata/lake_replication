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

    def test_host_client_contract(self):
        subprocess.run([sys.executable, '-c', r"""
from argparse import Namespace
from types import SimpleNamespace
from unittest.mock import patch
from latency_postgres_session import HostPostgresSession, loopback_port
from managed_latency import Latency, timed_sql, timing

assert loopback_port('127.0.0.1:32784\n') == 32784
for invalid in ('0.0.0.0:5432', '127.0.0.1:65536', '127.0.0.1:0', '127.0.0.1:1\n127.0.0.1:2'):
    try:
        loopback_port(invalid)
    except RuntimeError:
        continue
    raise AssertionError(invalid)

class Cursor:
    sets = [None, [('10', 1700000000000000)], None, None, [(1700000000002000,)]]

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        pass

    def execute(self, sql, *, prepare):
        assert sql == request and prepare is False
        self.position = 0

    @property
    def description(self):
        return self.sets[self.position]

    def fetchall(self):
        return self.description

    def nextset(self):
        self.position += 1
        return self.position < len(self.sets)

connection = SimpleNamespace(cursor=Cursor, close=lambda: None)

def connect(**kwargs):
    assert kwargs['host'] == kwargs['hostaddr'] == '127.0.0.1'
    assert kwargs['dbname'] == 'capture' and kwargs['port'] == 32784
    assert kwargs['autocommit'] and kwargs['cursor_factory'] is Cursor
    return connection

with patch.dict('os.environ', LAKE_MANAGED_NATIVE_ARCHIVE='managed_latency.py'):
    args = Namespace(transactions=48, interval=.125, naptime=20, single_request=False)
    legacy = Latency('ordered', args)
    args.application_transport = 'host-postgres'
    probe = Latency('ordered', args)
assert not legacy.single_request and probe.single_request
assert not any('latency-loopback' in arg for arg in legacy.compose)
assert probe.compose[:3] == legacy.compose[:3]
assert probe.compose[4:-2] == legacy.compose[4:]
sql = probe.transaction_sql(1)
request = timed_sql(sql, True, psql=False)
assert request == timed_sql(sql, True).replace(r'\;', ';')
with patch.dict('sys.modules', psycopg=SimpleNamespace(connect=connect, ClientCursor=Cursor,
                  __version__='mock', pq=SimpleNamespace(version=lambda: 180000))):
    client = HostPostgresSession(32784)
    result = timing(client.query(request), 3000000, 80000)
    assert result['xid'] == 10 and result['client_ms'] == 3 and result['outside_window_ms'] == 1
    assert client.identity['libpq_version'] == 180000
    client.close()
"""], cwd=HERE, check=True)

    def test_refuses_missing_mode(self):
        result = subprocess.run([sys.executable, 'managed_latency.py', '--order', 'application',
                                 'journaled', 'ordered', 'ordered'], cwd=HERE, text=True, capture_output=True)
        self.assertEqual(result.returncode, 2)
        self.assertIn('each mode exactly once', result.stderr)
