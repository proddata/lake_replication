"""Exercise private capacity SQL in a fresh interpreter to isolate probe imports."""
from pathlib import Path
import subprocess
import sys
import unittest

HERE = Path(__file__).resolve().parents[2] / 'experiments/wal_direct/consolidation'


class GroupedCapacityTests(unittest.TestCase):
    def test_overlay_and_workload(self):
        # The harness imports the local probe and mutates sys.path. Avoid
        # shadowing the other suites' probe, session and publication modules.
        subprocess.run([sys.executable, '-c', '''
from cap_check import grouped_sql, HERE, workload
source = (HERE / 'publish.sql').read_bytes()
raised = grouped_sql(source)
if raised == source.decode() or raised.replace('BETWEEN 1 AND 128', 'BETWEEN 1 AND 32') != source.decode():
    raise AssertionError('unexpected changes to grouped publisher')
try:
    grouped_sql(source + b'-- drift')
except ValueError:
    pass
else:
    raise AssertionError('accepted unreviewed publisher')
if list(workload(128)).count('COMMIT;') != 128 or list(workload(128))[:len(list(workload()))] != list(workload()):
    raise AssertionError('workloads diverged')
'''], cwd=HERE, check=True)
