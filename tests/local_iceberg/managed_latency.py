#!/usr/bin/env python3
"""Compare application-only, journaled, ordered and grouped client and backend timings."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
import platform
import re
import statistics
import sys
import threading
import time
import uuid

from benchmark import percentile
from latency_postgres_session import HostPostgresSession, loopback_port
from managed_grouped_benchmark import CGROUP_EXTRA, ManagedBaseline
from probe import LocalIcebergProbe, ROOT
from session import Session

MODES = ('application', 'journaled', 'ordered', 'grouped')
CAP = ROOT / 'experiments/wal_direct/benchmark_batch_cap.sql'
CPU_STAT = """result['cpu.stat'] = {
    key: int(value) for key, value in
    (line.split() for line in (cgroup / 'cpu.stat').read_text().splitlines())
}"""
LATENCY_CGROUP = CGROUP_EXTRA.replace('print(json.dumps(result))', CPU_STAT + '\nprint(json.dumps(result))')


def timed_sql(statement, single_request, *, psql=True):
    # transaction_timestamp() dates back to BEGIN. psql normally sends each
    # statement separately. Its escaped semicolon keeps the whole query together.
    xid = 'SELECT pg_current_xact_id()::text;'
    if statement.count(xid) != 1 or not statement.endswith('COMMIT'):
        raise ValueError('unexpected mixed transaction shape')
    statement = statement.replace(xid, xid[:-1] + ',(extract(epoch FROM transaction_timestamp())*1000000)::bigint;')
    if single_request:
        # statement_timestamp() would be the original request timestamp.
        statement += ';SELECT (extract(epoch FROM clock_timestamp())*1000000)::bigint'
        return statement.replace(';', r'\;') if psql else statement
    return statement + ';SELECT (extract(epoch FROM statement_timestamp())*1000000)::bigint'


def timing(rows, elapsed_ns, start_lag_ns):
    first, end = rows
    xid, begin = map(int, first.split('|'))
    window_us = int(end) - begin
    if window_us < 0:
        raise ValueError('backend clock moved backwards')
    return dict(xid=xid, client_ms=elapsed_ns / 1e6, backend_window_ms=window_us / 1000,
                outside_window_ms=(elapsed_ns - 1000 * window_us) / 1e6, start_lag_ms=start_lag_ns / 1e6)


def lsn_number(lsn):
    high, low = lsn.split('/')
    return (int(high, 16) << 32) | int(low, 16)


def distribution(values):
    return dict(median=statistics.median(values), p95=percentile(values, .95),
                p99=percentile(values, .99), maximum=max(values))


def summarize(samples):
    result = {}
    for key in ('client_ms', 'backend_window_ms', 'outside_window_ms', 'start_lag_ms'):
        values = [s[key] for s in samples]
        result[key] = distribution(values)
    return result


def publication_metrics(samples, commits):
    upper_bounds = []
    peak = 0
    for sample in samples:
        published = sample['published']
        if published is None:
            continue
        peak = max(peak, sample['offered'] - published)
        for receipt in commits[len(upper_bounds):min(published, sample['offered'])]:
            upper_bounds.append(max(0, sample['received_monotonic_seconds'] - receipt))
    if len(upper_bounds) != len(commits):
        raise RuntimeError('publication observations do not cover all measured commits')
    return dict(sampled_peak_backlog=peak, observed_publication_upper_bound_seconds=distribution(upper_bounds))


class Latency(ManagedBaseline):
    def __init__(self, mode, args):
        super().__init__(mode, args.transactions, args.interval, args.naptime)
        self.mode = mode
        self.direct = mode in ('ordered', 'grouped')
        self.mirror = mode != 'application'
        self.application_transport = getattr(args, 'application_transport', 'docker-psql')
        self.application_wal_io = getattr(args, 'application_wal_io', False)
        self.single_request = args.single_request or self.application_transport == 'host-postgres'
        if self.application_transport == 'host-postgres':
            self.compose += ['-f', str(ROOT / 'tests/local_iceberg/latency-loopback.compose.yml')]
        self.sample_seconds = getattr(args, 'sample_seconds', 0)
        self.sync_commit = getattr(args, 'synchronous_commit', 'on')
        self.maintenance = getattr(args, 'maintenance', 'on')
        self.archive_revision = getattr(args, 'archive_source_revision', None)
        self.committed = []
        self.samples = []
        self.sample_errors = []
        self.evidence.update(scope=__doc__, mode=mode, single_request=self.single_request,
            publication_strategy=mode if self.direct else None,
            methodology='Same installed opt-in bundle, cgroups, warmup, mixed SQL, maintenance and pacing. '
            'Journal uses a disposable next_batch cap and native uses the installed coalescing shim. '
            'One warmed persistent psql session. Configurable sparse SQL observation matches cadence. '
            'Client timing includes Docker transport and a post-commit timestamp query. Backend window '
            'runs from BEGIN to the first post-COMMIT statement, including local psql exchanges in '
            'the default protocol. Single-request mode sends one query and uses clock_timestamp after '
            'COMMIT. Neither window isolates fsync or CPU. Outside time is a paired residual. '
            'Fixed-rate pacing catches up after stalls. Start lag measures missed schedule time. '
            'WAL I/O aggregates each backend type. Wait and throttling samples cannot attribute an individual stall.',
            sample_seconds=self.sample_seconds, synchronous_commit=self.sync_commit,
            native_autovacuum=self.maintenance, observations=self.samples,
            transaction_finished_monotonic_seconds=self.committed)

        if self.application_transport == 'host-postgres':
            self.evidence.update(application_transport='host-postgres',
                observation_transport='docker-psql',
                methodology='Identical installed bundle, fixture caps, warmup, mixed SQL, maintenance and pacing. '
                'The application uses one persistent host Psycopg ClientCursor over the published loopback port. '
                'One simple-query request includes BEGIN through COMMIT and a post-commit clock_timestamp. '
                'Client time includes loopback Docker forwarding, host scheduling, protocol and result decoding. '
                'The backend window spans transaction start through the post-commit clock sample. '
                'The residual is paired per request. It includes work outside the backend window. '
                'The observer, resource sampling and drain checks retain the Docker psql path and selected cadence.')

    def provenance(self):
        LocalIcebergProbe.provenance(self)
        self.evidence['archive_source_revision'] = self.command(
            ['tar', '-xOzf', str(self.archive), '--include', '*/SOURCE_REVISION']).stdout.strip()
        self.check('installed archive source revision matches requested revision',
                   self.evidence['archive_source_revision'], self.archive_revision or self.evidence['source_commit'])
        self.evidence['files_sha256'][str(CAP.relative_to(ROOT))] = hashlib.sha256(CAP.read_bytes()).hexdigest()
        pinned = self.command(['git', '-C', str(ROOT), 'rev-parse', 'HEAD:vendor/pg_lake']).stdout.strip()
        self.check('runtime source checkout matches pinned pg_lake', self.evidence['pg_lake_revision'], pinned)
        self.evidence['host'] = dict(platform=platform.platform(), python=platform.python_version(),
            docker=self.command(['docker', 'version', '--format', '{{json .}}']).stdout.strip(),
            vm=self.command(['docker', 'info', '--format',
                '{{.NCPU}} CPUs; {{.MemTotal}} bytes; {{.KernelVersion}}; {{.Architecture}}']).stdout.strip())

    def prepare(self):
        self.setup()
        self.evidence['installed_journal_binary_sha256'] = self.command(
            self.compose + ['exec', '-T', 'postgres', 'sha256sum',
                '/usr/local/bin/lake-replication-receiver', '/usr/local/bin/lake-replication-publisher',
                '/usr/local/bin/lake-replication-supervisor']).stdout.splitlines()
        self.sql('''ALTER DATABASE capture SET track_wal_io_timing=on;
                    ALTER DATABASE capture SET lake_replication.publish_interval_ms=1000;
                    ALTER DATABASE capture SET lake_replication.group_independent_inserts=on''')
        if self.maintenance == 'off':
            self.sql("ALTER SYSTEM SET pg_lake_iceberg.autovacuum='off'")
            self.sql('SELECT pg_reload_conf()')
            self.wait('SHOW pg_lake_iceberg.autovacuum', 'off')
        warmup = "BEGIN; INSERT INTO a VALUES (0,'warmup'); INSERT INTO b VALUES (0,'warmup'); COMMIT"
        if self.direct:
            self.start_subscription()
            self.wait_initial_copy()
        elif self.mirror:
            self.sql(CAP.read_text())
            self.sql("ALTER DATABASE capture SET lake_direct.benchmark_batch_cap='32'")
            LocalIcebergProbe.start_subscription(self)
            LocalIcebergProbe.wait_initial_copy(self)
            self.sql(warmup)
            self.wait('SELECT count(*) FROM iceberg_mirror.a', '1')
            self.wait('SELECT count(*) FROM iceberg_mirror.b', '1')
            LocalIcebergProbe.equal(self)
        else:
            self.sql(warmup)
            self.check('application-only control has no subscriptions',
                       self.value('SELECT count(*) FROM lake_replication.subscriptions'), '0')

    def application_session(self):
        if self.application_transport == 'docker-psql':
            return Session(self.application_sql_args())
        address = self.command(self.compose + ['port', 'postgres', '5432']).stdout
        client = HostPostgresSession(loopback_port(address))
        self.evidence['application_driver'] = client.identity
        return client

    def write(self):
        samples = self.evidence['timings'] = []
        client = self.application_session()
        try:
            self.check('persistent application connection warmed', client.query(
                f"SET application_name='managed_latency'; SET synchronous_commit={self.sync_commit}; "
                'SHOW synchronous_commit'), [self.sync_commit])
            self.evidence['select_one_before_ms'] = self.transport_control(client)
            if self.application_wal_io:
                self.evidence['application_wal_io_before'] = self.application_backend_wal_io(client)
            started = time.monotonic_ns()
            for i in range(self.transactions):
                if self.sample_errors:
                    raise RuntimeError(self.sample_errors[0])
                sql = timed_sql(self.transaction_sql(i), self.single_request,
                                psql=self.application_transport == 'docker-psql')
                target = started + round(i * self.interval * 1e9)
                wait = target - time.monotonic_ns()
                if wait > 0:
                    time.sleep(wait / 1e9)
                begin = time.monotonic_ns()
                rows = client.query(sql)
                end = time.monotonic_ns()
                sample = timing(rows, end - begin, begin - target)
                xid = sample['xid']
                if xid > 4294967295 or (self.application_xids and xid <= self.application_xids[-1]):
                    raise RuntimeError('unexpected XID ordering or wrap')
                self.application_xids.append(xid)
                sample['post_commit_epoch_us'] = int(rows[1])
                samples.append(sample)
                self.committed.append(end / 1e9)
                if (i + 1) % 480 == 0:
                    print(f'{self.mode}: {i + 1}/{self.transactions} application commits', flush=True)
            elapsed = (end - started) / 1e9
            self.evidence.update(latency=summarize(samples), write_seconds=elapsed,
                                 achieved_transactions_per_second=len(samples) / elapsed,
                                 select_one_after_ms=self.transport_control(client))
            if self.application_wal_io:
                self.evidence['application_wal_io_after'] = self.application_backend_wal_io(client)
            return end / 1e9
        finally:
            client.close()

    def transport_control(self, client):
        values = []
        for _ in range(32):
            started = time.monotonic_ns()
            if client.query('SELECT 1') != ['1']:
                raise RuntimeError('transport control failed')
            values.append((time.monotonic_ns() - started) / 1e6)
        return distribution(values)

    @staticmethod
    def application_backend_wal_io(client):
        client.query('SELECT pg_stat_force_next_flush()')
        rows = client.query('''SELECT jsonb_build_object('pid', pg_backend_pid(),
            'write_bytes', sum(write_bytes), 'write_ms', sum(write_time),
            'fsyncs', sum(fsyncs), 'fsync_ms', sum(fsync_time))::text
            FROM pg_stat_get_backend_io(pg_backend_pid()) WHERE object='wal' ''')
        return json.loads(rows[0])

    def resources(self):
        return {service: json.loads(self.command(self.compose + ['exec', '-T', '-u', 'postgres',
                service, 'python3', '-c', LATENCY_CGROUP]).stdout) for service in ('postgres', 'pgduck')}

    def observe(self, client):
        offered = len(self.committed)
        if self.direct:
            progress = f'''SELECT commits-1 AS published, replay_lsn, published_lsn, s.confirmed_flush_lsn,
                s.restart_lsn, s.confirmed_flush_lsn = replay_lsn AND replay_lsn = published_lsn AS drained
                FROM {self.stream} JOIN pg_replication_slots s USING (slot_name)'''
        elif self.mirror:
            xids = ','.join(map(str, self.application_xids[:offered]))
            progress = f'''SELECT t.published, c.staged_lsn AS replay_lsn, c.published_lsn,
                r.confirmed_flush_lsn, r.restart_lsn,
                r.confirmed_flush_lsn >= t.end_lsn AND c.staged_lsn >= t.end_lsn
                    AND c.published_lsn >= t.end_lsn AS drained
                FROM lake_replication.subscriptions s
                JOIN lake_replication.checkpoints c USING (subscription_id)
                JOIN pg_replication_slots r USING (slot_name)
                CROSS JOIN LATERAL (SELECT count(*) FILTER (WHERE state='published') AS published,
                    max(end_lsn) AS end_lsn FROM lake_replication.transactions
                    WHERE subscription_id=s.subscription_id AND xid=ANY(ARRAY[{xids}]::bigint[])) t
                WHERE s.subscription_name='local_iceberg' '''
        else:
            progress = '''SELECT NULL::bigint AS published, NULL::pg_lsn AS replay_lsn,
                NULL::pg_lsn AS published_lsn, NULL::pg_lsn AS confirmed_flush_lsn,
                NULL::pg_lsn AS restart_lsn, NULL::boolean AS drained'''
        dispatched = time.monotonic()
        rows = client.query(f'''WITH progress AS ({progress})
            SELECT to_jsonb(progress) || jsonb_build_object(
                'wal_insert_lsn', pg_current_wal_insert_lsn(), 'wal_flush_lsn', pg_current_wal_flush_lsn(),
                'postgres_time', clock_timestamp(),
                'wal_insert_flush_gap_bytes', pg_wal_lsn_diff(pg_current_wal_insert_lsn(), pg_current_wal_flush_lsn()),
                'retained_wal_bytes', pg_wal_lsn_diff(pg_current_wal_insert_lsn(), restart_lsn),
                'wait_events', (SELECT jsonb_agg(jsonb_build_array(backend_type, state, wait_event_type, wait_event))
                    FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND state IS DISTINCT FROM 'idle'))
            FROM progress''')
        received = time.monotonic()
        sample = json.loads(rows[0])
        sample.update(offered=offered, dispatched_monotonic_seconds=dispatched,
                      received_monotonic_seconds=received)
        self.samples.append(sample)
        if self.direct:
            # A slot can be read after a newer commit than the receipt snapshot.
            # Recheck a possible crossing before failing a measured arm.
            check = f'''SELECT s.confirmed_flush_lsn <= replay_lsn AND replay_lsn = published_lsn
                FROM {self.stream} JOIN pg_replication_slots s USING (slot_name)'''
            if lsn_number(sample['confirmed_flush_lsn']) > lsn_number(sample['replay_lsn']):
                if client.query(check) != ['t']:
                    raise RuntimeError(f'WAL feedback exceeds the durable receipt: {sample}')
        return sample

    def observe_during_writes(self, client, stop):
        try:
            while not stop.wait(self.sample_seconds):
                self.observe(client)
        except Exception as error:
            self.sample_errors.append(str(error))

    def wal_io(self, client):
        return json.loads(client.query('''SELECT jsonb_object_agg(backend_type, counters) FROM (
            SELECT backend_type, jsonb_build_object('write_bytes', sum(write_bytes),
                'write_ms', sum(write_time), 'fsyncs', sum(fsyncs), 'fsync_ms', sum(fsync_time)) counters
            FROM pg_stat_io WHERE object='wal' GROUP BY backend_type) io''')[0])

    def verify_journal(self):
        xids = ','.join(map(str, self.application_xids))
        batches = json.loads(self.value(f'''SELECT json_agg(n) FROM (
            SELECT count(*) n FROM lake_replication.transactions
            WHERE state='published' AND xid=ANY(ARRAY[{xids}]::bigint[]) AND batch_id IS NOT NULL
            GROUP BY batch_id ORDER BY batch_id) t'''))
        self.check('journal publishes all source transactions', sum(batches), self.transactions)
        self.check('journal respects the transaction cap', max(batches) <= 32, True)
        self.evidence['journal_application_commits_per_batch'] = batches
        logs = self.command(self.compose + ['logs', '--no-color', 'postgres']).stdout
        self.evidence['vacuum_events'] = [dict(table=table, seconds=float(seconds))
            for table, seconds in re.findall(r'Vacuuming iceberg table (\S+) on database \S+ took ([0-9.]+) s', logs)]
        self.evidence['journal_service'] = json.loads(self.value('''SELECT jsonb_build_object(
            'total_failures', total_failures, 'reconnections', reconnections, 'publisher_cycles', publisher_cycles)
            FROM lake_replication.subscription_status WHERE subscription_name='local_iceberg' '''))

    def exercise(self):
        self.prepare()
        observer = Session(self.sql_args())
        stop = threading.Event()
        sampler = None
        try:
            before = self.resources()
            self.evidence['before'] = before
            self.evidence['wal_io_before'] = self.wal_io(observer)
            baseline = self.observe(observer)
            self.evidence['host_load_before'] = os.getloadavg()
            if self.sample_seconds:
                sampler = threading.Thread(target=self.observe_during_writes, args=(observer, stop))
                sampler.start()
            try:
                finished = self.write()
            finally:
                stop.set()
                if sampler:
                    sampler.join()
            if self.sample_errors:
                raise RuntimeError(self.sample_errors[0])
            final = self.observe(observer)
            deadline = finished + 90
            if self.mirror:
                while final['published'] != self.transactions or not final['drained']:
                    if time.monotonic() > deadline:
                        break
                    time.sleep(.2)
                    final = self.observe(observer)
                drain = final['received_monotonic_seconds'] - finished
                drained = final['published'] == self.transactions and final['drained'] and drain <= 90
                self.evidence['observed_drain_seconds'] = drain if drained else None
                if self.sample_seconds and drained:
                    self.evidence.update(publication_metrics(self.samples, self.committed))
            after = self.resources()
            self.evidence.update(after=after, wal_io_after=self.wal_io(observer),
                host_load_after=os.getloadavg(),
                wal_generated_bytes=int(observer.query('SELECT pg_wal_lsn_diff('
                    f"'{final['wal_insert_lsn']}', '{baseline['wal_insert_lsn']}')")[0]),
                sampled_peak_retained_wal_bytes=max((sample['retained_wal_bytes'] for sample in self.samples
                    if sample['retained_wal_bytes'] is not None), default=None),
                cpu_stat_delta={service: {key: value - before[service]['cpu.stat'][key]
                    for key, value in metrics['cpu.stat'].items()} for service, metrics in after.items()})
        finally:
            observer.close()
        for service, mb in [('postgres', 512), ('pgduck', 2048)]:
            quota, period = after[service]['cpu.max'].split()
            self.check(service + ' one CPU', quota, period)
            self.check(service + ' memory limit', int(after[service]['memory.max']), mb * 1024**2)
            self.check(service + ' swap disabled', after[service]['memory.swap.max'], '0')
            self.check(service + ' no OOM kills', after[service]['memory.events']['oom_kill'], 0)
        self.verify_source()
        if self.mirror:
            self.check('all source commits published and WAL feedback drained within 90 seconds', drained, True)
            self.equal()
            if self.direct:
                self.frontier()
                self.collect_runtime()
                self.verify_publications()
            else:
                self.verify_journal()
        else:
            self.evidence['final_rows_sha256'] = {table: hashlib.sha256(self.value(
                f'SELECT row_to_json(t)::text FROM (TABLE public.{table} ORDER BY id) t').encode()).hexdigest()
                for table in 'ab'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--transactions', type=int, default=480)
    parser.add_argument('--interval', type=float, default=.125)
    parser.add_argument('--naptime', type=int, default=20)
    parser.add_argument('--single-request', action='store_true', help='send all statements in one psql request')
    parser.add_argument('--application-transport', choices=('docker-psql', 'host-postgres'),
                        default='docker-psql', help='host-postgres uses Psycopg 3.1+ and one simple-query request')
    parser.add_argument('--application-wal-io', action='store_true',
                        help='sample application-backend WAL I/O before and after the timed requests')
    parser.add_argument('--archive-source-revision',
                        help='exact archive source commit when using a harness-only revision')
    parser.add_argument('--sample-seconds', type=float, default=5,
                        help='interval between observations, or zero to skip concurrent observations')
    parser.add_argument('--synchronous-commit', choices=['on', 'off'], default='on',
                        help='application-session durability setting for disposable diagnostic controls')
    parser.add_argument('--maintenance', choices=['on', 'off'], default='on',
                        help='pg_lake autovacuum setting for disposable diagnostic controls')
    parser.add_argument('--order', nargs=4, choices=MODES, default=list(MODES))
    args = parser.parse_args()
    if args.application_transport == 'host-postgres':
        args.single_request = True
        try:
            from psycopg import ClientCursor
        except ImportError:
            parser.error('host-postgres requires Psycopg 3.1+ with ClientCursor')
    if set(args.order) != set(MODES):
        parser.error('specify each mode exactly once')
    if not (16 <= args.transactions <= 10000 and .1 <= args.interval <= .5 and 5 <= args.naptime <= 60):
        parser.error('use 16–10,000 transactions, a 0.1–0.5 second interval and a 5–60 second naptime')
    if args.sample_seconds != 0 and not 2 <= args.sample_seconds <= 60:
        parser.error('use a sample interval of zero or 2–60 seconds')
    if args.archive_source_revision and not re.fullmatch('[0-9a-f]{40}', args.archive_source_revision):
        parser.error('use a full lowercase Git SHA-1 for the archive source revision')
    stamp = datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')
    output = ROOT / '.qualification' / f'managed-latency-{stamp}-{uuid.uuid4().hex[:8]}'
    output.mkdir(parents=True)
    path = output / 'results.json'
    print(f'Latency evidence: {path}', flush=True)
    settings = vars(args).copy()
    if args.application_transport == 'docker-psql':
        settings.pop('application_transport')
    if not args.application_wal_io:
        settings.pop('application_wal_io')
    result = dict(settings=settings, status='running', runs={})
    try:
        errors = []
        for mode in args.order:
            print(f'Starting {mode}', flush=True)
            probe = Latency(mode, args)
            failed = probe.run()
            evidence = probe.evidence
            result['runs'][mode] = dict(status=evidence['status'], latency=evidence.get('latency'),
                results=str((probe.output / 'results.json').relative_to(ROOT)))
            if failed:
                errors.append(f"{mode} fixture failed: {evidence.get('error', 'cleanup failed')}")
            else:
                if args.application_transport == 'host-postgres':
                    identity = evidence['application_driver']
                    if result.setdefault('application_driver', identity) != identity:
                        errors.append(f'unmatched application driver for {mode}')
                for key in ('archive_sha256', 'postgresql_version', 'installed_native_binary_sha256', 'images',
                            'installed_journal_binary_sha256', 'native_runtime_library_sha256',
                            'final_rows_sha256', 'files_sha256', 'host'):
                    if not evidence[key] or result.setdefault(key, evidence[key]) != evidence[key]:
                        errors.append(f'unmatched {key} for {mode}')
                print(mode, evidence['latency'], flush=True)
            path.write_text(json.dumps(result, indent=2) + '\n')
        if errors:
            raise RuntimeError(' | '.join(errors))
        result['status'] = 'passed'
        return 0
    except Exception as exc:
        result.update(status='error', error=str(exc))
        print(f'ERROR: {exc}', file=sys.stderr)
        return 1
    finally:
        path.write_text(json.dumps(result, indent=2) + '\n')


if __name__ == '__main__':
    sys.exit(main())
