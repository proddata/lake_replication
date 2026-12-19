#!/usr/bin/env python3
"""Compare application-only, journaled, ordered and grouped client and backend timings."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import statistics
import sys
import time
import uuid

from benchmark import LocalBenchmark, percentile
from managed_grouped_benchmark import ManagedBaseline
from probe import LocalIcebergProbe, ROOT
from session import Session

MODES = ('application', 'journaled', 'ordered', 'grouped')
CAP = ROOT / 'experiments/wal_direct/benchmark_batch_cap.sql'


def timed_sql(statement, single_request):
    # transaction_timestamp() dates back to BEGIN. psql normally sends each
    # statement separately. Its escaped semicolon keeps the whole query together.
    xid = 'SELECT pg_current_xact_id()::text;'
    if statement.count(xid) != 1 or not statement.endswith('COMMIT'):
        raise ValueError('unexpected mixed transaction shape')
    statement = statement.replace(xid, xid[:-1] + ',(extract(epoch FROM transaction_timestamp())*1000000)::bigint;')
    if single_request:
        # statement_timestamp() would be the original request timestamp.
        return statement.replace(';', r'\;') + r'\;SELECT (extract(epoch FROM clock_timestamp())*1000000)::bigint'
    return statement + ';SELECT (extract(epoch FROM statement_timestamp())*1000000)::bigint'


def timing(rows, elapsed_ns, start_lag_ns):
    first, end = rows
    xid, begin = map(int, first.split('|'))
    window_us = int(end) - begin
    if window_us < 0:
        raise ValueError('backend clock moved backwards')
    return dict(xid=xid, client_ms=elapsed_ns / 1e6, backend_window_ms=window_us / 1000,
                outside_window_ms=(elapsed_ns - 1000 * window_us) / 1e6, start_lag_ms=start_lag_ns / 1e6)


def summarize(samples):
    result = {}
    for key in ('client_ms', 'backend_window_ms', 'outside_window_ms', 'start_lag_ms'):
        values = [s[key] for s in samples]
        result[key] = dict(median=statistics.median(values), p95=percentile(values, .95),
                           p99=percentile(values, .99), maximum=max(values))
    return result


class Latency(ManagedBaseline):
    def __init__(self, mode, args):
        super().__init__(mode, args.transactions, args.interval, args.naptime)
        self.mode = mode
        self.direct = mode in ('ordered', 'grouped')
        self.mirror = mode != 'application'
        self.single_request = args.single_request
        self.evidence.update(scope=__doc__, mode=mode, single_request=self.single_request,
            publication_strategy=mode if self.direct else None,
            methodology='Same installed opt-in bundle, cgroups, warmup, mixed SQL, maintenance and pacing. '
            'Journal uses a disposable next_batch cap and native uses the installed coalescing shim. '
            'One warmed persistent psql session. No concurrent fixture observers during writes. '
            'Client timing includes Docker transport and a post-commit timestamp query. Backend window '
            'runs from BEGIN to the first post-COMMIT statement, including local psql exchanges in '
            'the default protocol. Single-request mode sends one query and uses clock_timestamp after '
            'COMMIT. Neither window isolates fsync or CPU. Outside time is a paired residual. '
            'Fixed-rate pacing catches up after stalls. Start lag measures missed schedule time.')

    def provenance(self):
        super().provenance()
        self.evidence['files_sha256'][str(CAP.relative_to(ROOT))] = hashlib.sha256(CAP.read_bytes()).hexdigest()
        pinned = self.command(['git', '-C', str(ROOT), 'rev-parse', 'HEAD:vendor/pg_lake']).stdout.strip()
        self.check('runtime source checkout matches pinned pg_lake', self.evidence['pg_lake_revision'], pinned)

    def prepare(self):
        self.setup()
        self.sql('''ALTER DATABASE capture SET lake_replication.publish_interval_ms=1000;
                    ALTER DATABASE capture SET lake_replication.group_independent_inserts=on''')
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

    def write(self):
        samples = self.evidence['timings'] = []
        client = Session(self.application_sql_args())
        try:
            self.check('persistent application connection warmed', client.query('SELECT 1'), ['1'])
            started = time.monotonic_ns()
            for i in range(self.transactions):
                sql = timed_sql(self.transaction_sql(i), self.single_request)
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
                samples.append(sample)
            self.evidence.update(latency=summarize(samples), write_seconds=(end - started) / 1e9)
            return end / 1e9
        finally:
            client.close()

    def verify_journal(self):
        xids = ','.join(map(str, self.application_xids))
        batches = json.loads(self.value(f'''SELECT json_agg(n) FROM (
            SELECT count(*) n FROM lake_replication.transactions
            WHERE state='published' AND xid=ANY(ARRAY[{xids}]::bigint[]) AND batch_id IS NOT NULL
            GROUP BY batch_id ORDER BY batch_id) t'''))
        self.check('journal publishes all source transactions', sum(batches), self.transactions)
        self.check('journal respects the transaction cap', max(batches) <= 32, True)
        self.evidence['journal_application_commits_per_batch'] = batches

    def exercise(self):
        self.prepare()
        before = self.resources()
        finished = self.write()
        if self.mirror:
            frontier = self.frontier if self.direct else lambda: LocalBenchmark.frontier(self)
            while frontier() != self.transactions:
                if time.monotonic() - finished > 90:
                    raise RuntimeError('mirror drain exceeded 90 seconds')
                time.sleep(.2)
            self.evidence['observed_drain_seconds'] = time.monotonic() - finished
            if self.evidence['observed_drain_seconds'] > 90:
                raise RuntimeError('mirror drain exceeded 90 seconds')
        after = self.resources()
        self.evidence.update(before=before, after=after)
        for service, mb in [('postgres', 512), ('pgduck', 2048)]:
            quota, period = after[service]['cpu.max'].split()
            self.check(service + ' one CPU', quota, period)
            self.check(service + ' memory limit', int(after[service]['memory.max']), mb * 1024**2)
            self.check(service + ' swap disabled', after[service]['memory.swap.max'], '0')
            self.check(service + ' no OOM kills', after[service]['memory.events']['oom_kill'], 0)
        self.verify_source()
        if self.mirror:
            self.equal()
            if self.direct:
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
    parser.add_argument('--order', nargs=4, choices=MODES, default=list(MODES))
    args = parser.parse_args()
    if set(args.order) != set(MODES):
        parser.error('specify each mode exactly once')
    if not (16 <= args.transactions <= 10000 and .1 <= args.interval <= .5 and 5 <= args.naptime <= 60):
        parser.error('use 16–10,000 transactions, a 0.1–0.5 second interval and a 5–60 second naptime')
    stamp = datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')
    output = ROOT / '.qualification' / f'managed-latency-{stamp}-{uuid.uuid4().hex[:8]}'
    output.mkdir(parents=True)
    path = output / 'results.json'
    print(f'Latency evidence: {path}', flush=True)
    result = dict(settings=vars(args), status='running', runs={})
    try:
        for mode in args.order:
            print(f'Starting {mode}', flush=True)
            probe = Latency(mode, args)
            failed = probe.run()
            evidence = probe.evidence
            result['runs'][mode] = dict(status=evidence['status'], latency=evidence.get('latency'),
                results=str((probe.output / 'results.json').relative_to(ROOT)))
            if failed:
                raise RuntimeError(f'{mode} fixture failed')
            for key in ('archive_sha256', 'postgresql_version', 'installed_native_binary_sha256', 'images',
                        'native_runtime_library_sha256', 'final_rows_sha256', 'files_sha256'):
                if not evidence[key] or result.setdefault(key, evidence[key]) != evidence[key]:
                    raise RuntimeError(f'unmatched {key} for {mode}')
            print(mode, evidence['latency'], flush=True)
            path.write_text(json.dumps(result, indent=2) + '\n')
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
