"""Sample resources during the installed Linux snapshot fixture."""
from collections import Counter
import json
from pathlib import Path
from queue import Empty
import re
from subprocess import TimeoutExpired
import threading
import time

from native_snapshot_exporter import Session


SAMPLE_INTERVAL_SECONDS = 0.25
QUERY_TIMEOUT_SECONDS = 2
MEMORY_CURRENT = Path('/sys/fs/cgroup/memory.current')


class SnapshotResources:
    """Observe the fixture from a dedicated connection and emit aggregate counters.

    Live temporary bytes cover PostgreSQL work files in the default tablespace.
    Completed temp counters cover the fixture database and may lag backend activity.
    Memory covers the PostgreSQL container cgroup. Peaks reflect sampled values.
    """

    def __init__(self, conninfo, slot):
        if not re.fullmatch(r'[a-z0-9_]{1,63}', slot):
            raise ValueError('invalid replication slot name')
        self._psql = ['psql', '-XAtqw', '-v', 'ON_ERROR_STOP=1', '--dbname',
                      conninfo + ' replication=false connect_timeout=2 application_name=snapshot_resources']
        self._query = f'''SELECT json_build_array(
            (SELECT coalesce(sum(size), 0) FROM pg_catalog.pg_ls_tmpdir()),
            (SELECT pg_catalog.pg_wal_lsn_diff(pg_catalog.pg_current_wal_insert_lsn(), restart_lsn)
             FROM pg_catalog.pg_replication_slots WHERE slot_name='{slot}'),
            temp_bytes, temp_files, stats_reset)
            FROM pg_catalog.pg_stat_database WHERE datname=pg_catalog.current_database()'''
        self._session = None
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._sample_periodically, name='snapshot-resources')
        self._started = None
        self._elapsed = None
        self._attempts = 0
        self._failures = Counter()
        self._memory = dict(samples=0, baseline_bytes=None, peak_bytes=None, final_bytes=None)
        self._wal = dict(samples=0, baseline_bytes=None, peak_bytes=None, final_bytes=None)
        self._temp = dict(samples=0, peak_live_bytes=None, completed_bytes_delta=None, completed_files_delta=None)
        self._temp_baseline = None
        self._temp_previous = None
        self._temp_counter_reset = False

    def __enter__(self):
        if self._started is not None:
            raise RuntimeError('snapshot resource sampler can only be used once')
        self._started = time.monotonic()
        self._sample('baseline_bytes')
        self._thread.start()
        return self

    def __exit__(self, *_):
        self._stop.set()
        self._thread.join()
        try:
            self._sample('final_bytes')
        finally:
            self._close_session()
            self._elapsed = round(time.monotonic() - self._started, 3)

    def _sample_periodically(self):
        while not self._stop.wait(SAMPLE_INTERVAL_SECONDS):
            self._sample()

    def _close_session(self, *, interrupted=False):
        if self._session is None:
            return
        try:
            if interrupted:
                self._session.process.kill()
            self._session.close()
        except (OSError, TimeoutExpired, ValueError):
            self._failures['postgres_close'] += 1
        finally:
            self._session = None

    @staticmethod
    def _record_bytes(metric, value, endpoint):
        metric['samples'] += 1
        peak = metric['peak_bytes']
        metric['peak_bytes'] = value if peak is None else max(peak, value)
        if endpoint:
            metric[endpoint] = value

    def _sample(self, endpoint=None):
        self._attempts += 1
        self._sample_postgres(endpoint)
        try:
            memory_bytes = int(MEMORY_CURRENT.read_text())
        except (OSError, ValueError):
            self._failures['cgroup_memory'] += 1
        else:
            self._record_bytes(self._memory, memory_bytes, endpoint)

    def _sample_postgres(self, endpoint):
        try:
            if self._session is None:
                self._session = Session(self._psql)
                self._session.query("SET statement_timeout='1s'", timeout=QUERY_TIMEOUT_SECONDS)
            row, = self._session.query(self._query, timeout=QUERY_TIMEOUT_SECONDS)
            live_bytes, retained_bytes, temp_bytes, temp_files, stats_reset = json.loads(row)
        except Empty:
            self._failures['postgres_timeout'] += 1
            self._close_session(interrupted=True)
            return
        except (OSError, RuntimeError, ValueError):
            self._failures['postgres_sample'] += 1
            self._close_session(interrupted=True)
            return

        if retained_bytes is None:
            self._failures['retained_wal_unavailable'] += 1
        else:
            self._record_bytes(self._wal, retained_bytes, endpoint)

        self._temp['samples'] += 1
        peak = self._temp['peak_live_bytes']
        self._temp['peak_live_bytes'] = live_bytes if peak is None else max(peak, live_bytes)
        if self._temp_previous is not None:
            previous_bytes, previous_files, previous_reset = self._temp_previous
            if stats_reset != previous_reset or temp_bytes < previous_bytes or temp_files < previous_files:
                self._failures['temp_counter_reset'] += 1
                self._temp_counter_reset = True
        self._temp_previous = (temp_bytes, temp_files, stats_reset)
        if endpoint == 'baseline_bytes':
            self._temp_baseline = (temp_bytes, temp_files)
        if endpoint == 'final_bytes' and self._temp_baseline is not None and not self._temp_counter_reset:
            baseline_bytes, baseline_files = self._temp_baseline
            self._temp['completed_bytes_delta'] = temp_bytes - baseline_bytes
            self._temp['completed_files_delta'] = temp_files - baseline_files

    def summary(self):
        """Return JSON-serializable evidence after the sampling window closes."""
        if self._elapsed is None:
            raise RuntimeError('snapshot resource sampler is still open')
        return dict(sample_interval_seconds=SAMPLE_INTERVAL_SECONDS, elapsed_seconds=self._elapsed,
                    sample_attempts=self._attempts, postgres_temp_files=self._temp.copy(),
                    retained_wal=self._wal.copy(), cgroup_memory=self._memory.copy(),
                    failures=dict(self._failures))
