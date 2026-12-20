#!/usr/bin/env python3
"""Compare installed managed native ordered and grouped publication under mixed load."""
import argparse
from collections import Counter
from datetime import datetime, timezone
import json
import re
import sys
import time
import uuid

from benchmark import LocalBenchmark, RESOURCE_CODE
from managed_native import ManagedNative
from probe import LocalIcebergProbe, ROOT
from wal_direct_compare import DirectComparison


# The managed launcher constructs a clean environment. Give both installed CDC
# executables the same test-only coalescing settings through their launch path.
COALESCING_SHIM = '''
worker=/usr/local/bin/lake-replication-direct
mv "$worker" "$worker.real"
cat > "$worker" <<'WRAPPER'
#!/bin/sh
export LAKE_DIRECT_PUBLISH_INTERVAL_MS=1000
export LAKE_DIRECT_BATCH_MAX_TRANSACTIONS=32
exec /usr/local/bin/lake-replication-direct.real "$@"
WRAPPER
chmod 755 "$worker"
sha256sum "$worker.real" /usr/local/bin/lake-replication-direct-init
'''

CGROUP_EXTRA = '''
from contextlib import redirect_stdout
from io import StringIO
with redirect_stdout(capture := StringIO()):
'''+''.join(f'    {line}\n' for line in RESOURCE_CODE.splitlines())+'''
result = json.loads(capture.getvalue())
cgroup = Path('/sys/fs/cgroup')
for name in ('cpu.max', 'memory.max', 'memory.swap.max', 'memory.peak'):
    result[name] = (cgroup / name).read_text().strip()
result['memory.events'] = dict((name, int(count)) for name, count in
    (line.split() for line in (cgroup / 'memory.events').read_text().splitlines()))
print(json.dumps(result))
'''


class ManagedBaseline(DirectComparison, ManagedNative):
    def __init__(self, strategy, transactions, interval, naptime):
        super().__init__('direct_coalesced', 'mixed', transactions, rows=4, interval=interval)
        self.strategy = strategy
        self.naptime = naptime
        self.last_progress = 0
        self.progress_samples = []
        self.compose += ['-f', str(ROOT / 'deploy/local/limits.compose.yml'),
                         '-f', str(ROOT / 'deploy/local/sizing.compose.yml')]
        self.evidence.update(scope=__doc__, publication_strategy=strategy,
            native_autovacuum_naptime_seconds=naptime, progress_samples=self.progress_samples,
            workload=dict(transactions=transactions, rows_per_table_per_transaction=self.rows,
                          transaction_interval_seconds=interval, text_bytes=256),
            publication_bounds=dict(interval_ms=1000, transactions=32, rows=4096, bytes=8388608),
            methodology='Fresh isolated volumes and the same installed archive, native runtime, '
            'maintenance, cgroup limits, workload and observers for both arms. The native controller '
            'selects the only variable, publication strategy. An identical executable shim sets '
            'the CDC coalescing bounds. One seed transaction verifies the installed path before '
            'measurement. PostgreSQL function statistics witness grouped planning in each arm. '
            'CPU includes database and engine observation overhead. Sampled lag includes observer '
            'delay. Final drain requires receipt and WAL feedback to converge within 90 seconds.')

    def provenance(self):
        LocalIcebergProbe.provenance(self)
        self.evidence['archive_source_revision'] = self.command(
            ['tar', '-xOzf', str(self.archive), '--include', '*/SOURCE_REVISION']).stdout.strip()
        self.check('installed archive source revision matches fixture source',
                   self.evidence['archive_source_revision'], self.evidence['source_commit'])

    def setup(self, mirror=False, seed=False):
        self.install()
        self.evidence['installed_native_binary_sha256'] = self.command(
            self.compose + ['exec', '-T', '-u', 'root', 'postgres', 'sh', '-ec',
                            COALESCING_SHIM]).stdout.splitlines()
        self.evidence['native_runtime_library_sha256'] = self.command(
            self.compose + ['exec', '-T', 'postgres', 'sh', '-ec',
                            'sha256sum "$(pg_config --pkglibdir)"/pg_lake*.so']).stdout.splitlines()
        self.evidence['postgresql_version'] = self.value('SHOW server_version')
        LocalIcebergProbe.setup(self, mirror=False, seed=False)
        self.sql('''CREATE ROLE native_worker LOGIN;
            GRANT SELECT ON a, b TO native_worker;
            ALTER DATABASE capture SET pg_lake_table.target_row_group_size_mb=16;
            ALTER DATABASE capture SET logical_decoding_work_mem='64kB';
            ALTER DATABASE capture SET track_functions='all';''')
        for setting, value in (('autovacuum_naptime', f'{self.naptime}s'),
                               ('log_autovacuum_min_duration', '0')):
            self.sql(f"ALTER SYSTEM SET pg_lake_iceberg.{setting}='{value}'")
        self.sql('SELECT pg_reload_conf()')
        self.wait("SELECT setting FROM pg_settings WHERE name='pg_lake_iceberg.autovacuum_naptime'", str(self.naptime))
        self.check('native autovacuum is enabled', self.value('SHOW pg_lake_iceberg.autovacuum'), 'on')
        self.command(self.compose + ['exec', '-T', '-u', 'postgres', 'postgres', 'sh', '-ec',
                                    'umask 077; cat > /tmp/managed-native.env'],
            input='LAKE_SOURCE_USER=local_source\nLAKE_DESTINATION_USER=native_worker\n'
                  'LAKE_SOURCE_TLS_MODE=disable\nLAKE_DESTINATION_TLS_MODE=disable\n')

    def start_subscription(self):
        self.sql('''CREATE SUBSCRIPTION managed_native CONNECTION
            'host=127.0.0.1 port=5432 dbname=capture user=local_source sslmode=disable'
            PUBLICATION local_iceberg_pub WITH(lake_target='iceberg',lake_publication_mode='native',
            lake_native_worker='native_worker',lake_target_schema='iceberg_mirror',
            lake_credential_file='/tmp/managed-native.env')''')
        self.subscription = int(self.value('''SELECT subscription_id FROM lake_replication.subscriptions
            WHERE subscription_name='managed_native' '''))
        self.stream = f'lake_direct_{self.subscription}.stream'
        slot = "SELECT active FROM pg_replication_slots WHERE slot_name='managed_native'"
        self.wait(slot, 't')
        self.wait(f'SELECT commits FROM {self.stream}', '0')
        self.sql('ALTER SUBSCRIPTION managed_native DISABLE')
        self.wait(slot, 'f')
        self.sql(f"SELECT lake_replication.set_native_publication_strategy({self.subscription}, '{self.strategy}')")
        self.check('controller has selected publication strategy', self.value(f'''SELECT publication_strategy
            FROM lake_replication.native_registration WHERE subscription_id={self.subscription}'''), self.strategy)
        self.sql('ALTER SUBSCRIPTION managed_native ENABLE')
        self.wait(slot, 't')

    def wait_initial_copy(self):
        self.sql("BEGIN; INSERT INTO a VALUES (0,'warmup'); INSERT INTO b VALUES (0,'warmup'); COMMIT")
        self.wait(f'SELECT commits FROM {self.stream} WHERE replay_lsn=published_lsn', '1')
        LocalIcebergProbe.equal(self)
        self.wait_feedback(self.subscription)
        self.warmup_lsn = self.value(f'SELECT published_lsn FROM {self.stream}')

    def resources(self):
        return {service: json.loads(self.command(self.compose + ['exec', '-T', '-u', 'postgres',
                service, 'python3', '-c', CGROUP_EXTRA]).stdout) for service in ('postgres', 'pgduck')}

    def frontier(self):
        observed_commits = len(self.application_xids)
        sample = json.loads(self.value(f'''SELECT json_build_object(
            'commits',commits-1,'publications',publications-1,'confirmed_flush',confirmed_flush_lsn,
            'published',published_lsn,'replay_floor',replay_lsn,'slot_sender',active_pid,
            'retained_wal_bytes',pg_wal_lsn_diff(pg_current_wal_insert_lsn(),restart_lsn),
            'safe_feedback',confirmed_flush_lsn <= replay_lsn AND replay_lsn = published_lsn,
            'files',(SELECT coalesce(json_object_agg(table_name::text,n),'{{}}'::json) FROM
                (SELECT table_name,count(*) n FROM lake_table.files WHERE table_name IN
                ('iceberg_mirror.a'::regclass,'iceberg_mirror.b'::regclass) GROUP BY table_name) f))
            FROM {self.stream} JOIN pg_replication_slots USING (slot_name)'''))
        self.progress_samples.append(dict(monotonic_seconds=time.monotonic(),
                                          observed_source_commits=observed_commits, **sample))
        if not sample['safe_feedback']:
            # The slot can reflect a commit newer than the observer SQL snapshot.
            if not self.progress_is_safe():
                raise RuntimeError(f'WAL feedback exceeds durable replay progress: {sample}')
        if time.monotonic() - self.last_progress >= 20:
            self.last_progress = time.monotonic()
            (self.output / 'progress.json').write_text(json.dumps(self.progress_samples[-1]) + '\n')
            print(f"Progress {self.strategy}: {sample['commits']}/{observed_commits} published; "
                  f"{sample['retained_wal_bytes']} bytes retained WAL", flush=True)
        if sample['commits'] > self.transactions:
            raise RuntimeError(f"Unexpected source receipt count: {sample['commits']}")
        if sample['commits'] == self.transactions and sample['confirmed_flush'] != sample['replay_floor']:
            return self.transactions - 1
        return sample['commits']

    def progress_is_safe(self):
        return self.value(f'''SELECT confirmed_flush_lsn <= replay_lsn AND replay_lsn=published_lsn
            FROM {self.stream} JOIN pg_replication_slots USING(slot_name)''') == 't'

    def collect_runtime(self):
        self.evidence['retained_wal_peak_bytes'] = max(
            (sample['retained_wal_bytes'] for sample in self.progress_samples), default=0)
        if not hasattr(self, 'subscription'):
            return
        worker_log = self.command(self.compose + ['exec', '-T', '-u', 'postgres', 'postgres', 'sh', '-ec',
            f'cat "$PGDATA"/lake_replication_logs/lake_replication_db*_{self.subscription}_supervisor.log']).stdout
        (self.output / 'native-supervisor.log').write_text(worker_log)
        logs = self.command(self.compose + ['logs', '--no-color', 'postgres']).stdout
        self.evidence['deadlock_retries'] = worker_log.count('direct_retry sqlstate=40P01')
        self.evidence['maximum_retries_for_one_publication'] = max(
            (int(n) for n in re.findall(r'direct_retry sqlstate=40P01 retry=([0-9]+)', worker_log)), default=0)
        self.evidence['vacuum_events'] = [dict(table=table, seconds=float(seconds)) for table, seconds in
            re.findall(r'Vacuuming iceberg table (\S+) on database \S+ took ([0-9.]+) s', logs)]
        self.publications = re.findall(r'direct_published end_lsn=(\S+) transactions=(\d+) '
                                       r'rows=(\d+) bytes=(\d+) reason=(\S+)', worker_log)

    def verify_publications(self):
        self.wait_feedback(self.subscription)
        final = self.progress_samples[-1]
        measured = self.publications[1:]
        self.check('the first publication was the warmup', self.publications[0][:2], (self.warmup_lsn, '1'))
        self.check('last worker publication matches durable checkpoint', measured[-1][0], final['published'])
        self.check('durable publication count matches measured batches', final['publications'], len(measured))
        self.check('all original source commits were published exactly once', sum(int(p[1]) for p in measured),
                   self.transactions)
        self.check('at least one publication comprises several source commits', any(int(p[1]) > 1 for p in measured), True)
        self.check('all batches meet the installed publication bounds',
                   all(int(n) <= 32 and int(rows) <= 4096 and int(size) <= 8388608
                       for _, n, rows, size, _ in measured), True)
        self.evidence['transactions_per_publication'] = dict(Counter(p[1] for p in measured))
        self.evidence['publication_flush_reasons'] = dict(Counter(p[4] for p in measured))
        fold_calls = f'''SELECT coalesce(sum(calls),0) FROM pg_stat_user_functions
            WHERE schemaname='lake_direct_{self.subscription}' AND funcname='plan_changes' '''
        if self.strategy == 'grouped':
            self.wait(f'SELECT ({fold_calls}) >= {len(self.publications)}', 't')
        calls = int(self.value(fold_calls))
        self.evidence['grouped_planning_calls'] = calls
        if self.strategy == 'grouped':
            self.check('grouped planning ran for the selected strategy', calls >= len(self.publications), True)
        else:
            self.check('ordered strategy uses no grouped planning', calls, 0)
        self.check('native publication does not stage bulk changes in the journal', self.value('''SELECT
            (SELECT count(*) FROM lake_replication.transactions) +
            (SELECT count(*) FROM lake_replication.changes)'''), '0')

    def exercise(self):
        try:
            LocalBenchmark.exercise(self)
        finally:
            try:
                self.collect_runtime()
            except Exception as error:
                self.evidence['diagnostic_error'] = str(error)
        if 'diagnostic_error' in self.evidence:
            raise RuntimeError(self.evidence['diagnostic_error'])
        self.verify_publications()
        self.check('native maintenance ran on both mirror tables',
                   {event['table'] for event in self.evidence['vacuum_events']}
                   >= {'iceberg_mirror.a', 'iceberg_mirror.b'}, True)
        measurement = self.evidence['measurement']
        for service, limit in (('postgres', 512), ('pgduck', 2048)):
            before, after = measurement['before'][service], measurement['after'][service]
            quota, period = after['cpu.max'].split()
            self.check(f'{service} has one CPU worth of quota', quota, period)
            self.check(f'{service} uses the requested memory cap', int(after['memory.max']), limit * 1024**2)
            self.check(f'{service} has swap disabled', after['memory.swap.max'], '0')
            self.check(f'{service} had no OOM kills', after['memory.events']['oom_kill'] - before['memory.events']['oom_kill'], 0)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--transactions', type=int, default=7200)
    parser.add_argument('--interval', type=float, default=0.125)
    parser.add_argument('--naptime', type=int, default=20)
    parser.add_argument('--order', choices=('ordered-first', 'grouped-first'), default='ordered-first')
    args = parser.parse_args()
    if not (16 <= args.transactions <= 10000 and 0.1 <= args.interval <= 0.5 and 5 <= args.naptime <= 60):
        parser.error('use 16–10,000 transactions, a 0.1–0.5 second interval and a 5–60 second naptime')
    stamp = datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')
    output = ROOT / '.qualification' / f'managed-grouped-baseline-{stamp}-{uuid.uuid4().hex[:8]}'
    output.mkdir(parents=True)
    pair = dict(settings=vars(args), runs={}, status='running')
    result_path = output / 'results.json'
    print(f'Pair evidence: {result_path}', flush=True)
    strategies = ('ordered', 'grouped') if args.order == 'ordered-first' else ('grouped', 'ordered')
    try:
        for strategy in strategies:
            print(f'Starting {strategy} arm', flush=True)
            probe = ManagedBaseline(strategy, args.transactions, args.interval, args.naptime)
            probe.run()
            pair['runs'][strategy] = dict(status=probe.evidence['status'],
                results=str((probe.output / 'results.json').relative_to(ROOT)),
                final_rows_sha256=probe.evidence.get('final_rows_sha256'))
            result_path.write_text(json.dumps(pair, indent=2) + '\n')
        ordered, grouped = (pair['runs'][strategy] for strategy in ('ordered', 'grouped'))
        pair['rows_match'] = bool(ordered['final_rows_sha256']) and ordered['final_rows_sha256'] == grouped['final_rows_sha256']
        pair['status'] = 'passed' if pair['rows_match'] and ordered['status'] == grouped['status'] == 'passed' else 'error'
    finally:
        result_path.write_text(json.dumps(pair, indent=2) + '\n')
    return int(pair['status'] != 'passed')


if __name__ == '__main__':
    sys.exit(main())
