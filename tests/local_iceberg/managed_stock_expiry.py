#!/usr/bin/env python3
"""Keep stock pg_lake repeatable-read transactions open through Iceberg maintenance."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from managed_stock_reader import ManagedStockReader
from managed_stock_pg_lake import STOCK_OVERRIDE
from session import Session


BEGIN = 'BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY'
READ = 'SELECT id,note FROM iceberg_mirror.a ORDER BY id'
VACUUM = 'VACUUM (VERBOSE) iceberg_mirror.a'
METADATA = """SELECT s.snapshot_id FROM iceberg_tables t
    CROSS JOIN LATERAL lake_iceberg.snapshots(t.metadata_location) s
    WHERE t.table_namespace='iceberg_mirror' AND t.table_name='a'
    ORDER BY s.sequence_number"""


class ManagedStockExpiry(ManagedStockReader):
    def __init__(self, override, delete_while_held):
        super().__init__(override, epochs=0, vacuum=True)
        self.delete_while_held = delete_while_held
        self.evidence.pop('requested_publications')
        self.evidence.update(scope=__doc__, delete_while_held=delete_while_held,
                             unqualified=['storage failures', 'connection pools',
                                          'external catalogs', 'hosted or release compatibility'])

    def inventory(self):
        output = self.command(self.compose + ['run', '--rm', '--no-deps', '--pull', 'never',
            '--entrypoint', '/bin/sh', 'storage-init', '-ec',
            'mc alias set push http://storage:9000 lake-push push-fixture-only >/dev/null; '
            'mc ls --recursive --json push/lake-push/iceberg/']).stdout
        entries = [json.loads(line) for line in output.splitlines()]
        self.check('MinIO listing returned success for all entries',
                   bool(entries) and all(entry['status'] == 'success' for entry in entries), True)
        return {'s3://lake-push/iceberg/' + entry['key'] for entry in entries}

    def maintenance(self, orphan_retention):
        result = self.sql(f"""SET statement_timeout='25s';
            SET lock_timeout='12s';
            SET application_name='stock_expiry_vacuum';
            SET pg_lake_iceberg.max_snapshot_age=1;
            SET pg_lake_engine.orphaned_file_retention_period={orphan_retention};
            {VACUUM};
        """)
        self.evidence.setdefault('vacuum_output', []).append(result.stderr)

    def publish_during_maintenance(self):
        # Hold only a's Iceberg catalog row. Verify maintenance has reached
        # this blocker, then publish a transaction touching only b.
        with closing(Session(self.sql_args())) as blocker, ThreadPoolExecutor(max_workers=1) as pool:
            blocker.query("SET idle_in_transaction_session_timeout='20s'; BEGIN")
            pid, = blocker.query('SELECT pg_backend_pid()')
            blocker.query("""SELECT table_name FROM lake_iceberg.tables_internal
                WHERE table_name='iceberg_mirror.a'::regclass FOR UPDATE""")
            maintenance = pool.submit(self.maintenance, 864000)
            try:
                self.wait(f"""SELECT count(*) FROM pg_stat_activity
                    WHERE application_name='stock_expiry_vacuum'
                      AND {pid}=ANY(pg_blocking_pids(pid))""", '1', timeout=10)
                self.sql("""INSERT INTO public.b VALUES (73,'publication during vacuum')""")
                self.wait("SELECT note FROM iceberg_mirror.b WHERE id=73",
                          'publication during vacuum', timeout=8)
                self.check('maintenance still waits when the native change is visible',
                           maintenance.done(), False)
            finally:
                blocker.query('ROLLBACK')
            maintenance.result(timeout=30)

    def read_held(self, session):
        try:
            return {'rows': session.query(READ)}
        except RuntimeError as exc:
            return {'error': str(exc)}

    def verify_retention_check(self):
        path = Path(__file__).resolve().parents[2] / 'deploy/pg_lake/check-reader-retention.sql'
        guard = path.read_text()
        self.evidence['retention_check'] = guard
        for seconds, budget, accept in ((None, 90, True), (91, 90, True), (90, 90, False),
                                        (0, 90, False), (90, 0, False)):
            setting = '' if seconds is None else f'SET pg_lake_engine.orphaned_file_retention_period={seconds};'
            result = self.command(self.sql_args() + ['-v', f'max_reader_seconds={budget}'],
                                  input=setting + '\n' + guard + "SELECT 'maintenance reached';\n", required=False)
            if accept:
                outcome = result.returncode == 0 and 'maintenance reached' in result.stdout
            else:
                outcome = (result.returncode != 0 and 'orphan retention must exceed' in result.stderr
                           and 'maintenance reached' not in result.stdout)
            self.check(f'retention {seconds} and budget {budget} enforce admission {accept}', outcome, True)

    def exercise(self):
        self.step('install the fresh bundle on stock pg_lake', self.install)
        self.verify_retention_check()
        subscription = self.step('bootstrap two tables with native direct', self.setup)
        self.sql("""ALTER FOREIGN TABLE iceberg_mirror.a OPTIONS (ADD autovacuum_enabled 'false');
            ALTER FOREIGN TABLE iceberg_mirror.b OPTIONS (ADD autovacuum_enabled 'false');
            INSERT INTO public.a VALUES (1,'before maintenance');
        """)
        self.wait('SELECT count(*) FROM iceberg_mirror.a', '2')
        self.equal()
        paths = self.value("""SELECT path FROM lake_table.files
            WHERE table_name='iceberg_mirror.a'::regclass AND content=0 ORDER BY path""").splitlines()
        self.evidence['original_data_files'] = paths
        self.check('the retained reader needs two old data files', len(paths), 2)
        first_snapshots = self.value(METADATA).splitlines()
        self.evidence['original_snapshot_ids'] = first_snapshots
        self.check('multiple original snapshots exist', len(first_snapshots) > 1, True)

        args = self.sql_args()
        args[args.index('-U') + 1] = 'stock_reader'
        expected = ['0|stable payload', '1|before maintenance']
        wanted = {'rows': expected}
        with ExitStack() as stack:
            readers = {name: stack.enter_context(closing(Session(args + ['-h', '127.0.0.1'])))
                       for name in ('early', 'late')}
            for name, reader in readers.items():
                reader.query("SET statement_timeout='10s'; SET idle_in_transaction_session_timeout='75s'; "
                             'SET pg_lake_table.enable_full_query_pushdown=off')
                self.check(f'{name} reader pins the old repeatable-read heap snapshot',
                           reader.query(f'{BEGIN}; SELECT id,note FROM public.a ORDER BY id'), expected)
            self.check('early reader opens the original mirror files', self.read_held(readers['early']), wanted)

            self.sql("""BEGIN;
                DELETE FROM public.a;
                INSERT INTO public.a VALUES (2,'replacement data');
                COMMIT;
                INSERT INTO public.a VALUES (3,'other replacement data');
            """)
            self.wait(READ, '2|replacement data\n3|other replacement data')
            # Use the object snapshot timestamps to ensure the one-second
            # policy can expire old snapshots even on a fast host.
            self.sql('SELECT pg_sleep(1.1)')
            self.step('expire snapshots and compact while native publication is active',
                      self.publish_during_maintenance)
            after_snapshots = self.value(METADATA).splitlines()
            self.evidence['snapshots_after_vacuum'] = after_snapshots
            self.check('vacuum removes all original snapshot IDs from current metadata',
                       bool(after_snapshots) and set(first_snapshots).isdisjoint(after_snapshots), True)
            current = set(self.value("""SELECT path FROM lake_table.files
                WHERE table_name='iceberg_mirror.a'::regclass AND content=0""").splitlines())
            self.evidence['current_data_files'] = sorted(current)
            self.check('compaction combines the two replacement data files', len(current), 1)
            queued = set(self.value("""SELECT path FROM lake_engine.deletion_queue
                WHERE table_name='iceberg_mirror.a'::regclass""").splitlines())
            self.evidence['queued_old_data_files'] = sorted(queued.intersection(paths))
            self.check('every old data file enters the deletion queue', set(paths) <= queued, True)
            self.check('old data files still exist under ordinary retention', set(paths) <= self.inventory(), True)
            self.evidence['reads_after_expiry'] = {name: self.read_held(reader) for name, reader in readers.items()}
            self.check('both retained readers see exact old rows after snapshot expiration',
                       self.evidence['reads_after_expiry'], {name: wanted for name in readers})

            if not self.delete_while_held:
                for reader in readers.values():
                    reader.query('COMMIT')
            self.step('vacuum with zero orphan file retention', lambda: self.maintenance(0))
            remaining = self.inventory()
            self.check('MinIO no longer lists either original data file', set(paths).isdisjoint(remaining), True)
            self.check('MinIO still lists all compacted data files', current <= remaining, True)
            if self.delete_while_held:
                self.evidence['reads_after_deletion'] = {
                    name: self.read_held(reader) for name, reader in readers.items()
                }

        self.sql("INSERT INTO public.a VALUES (4,'publication after cleanup')")
        self.wait("SELECT note FROM iceberg_mirror.a WHERE id=4", 'publication after cleanup')
        self.equal()
        stream = f'lake_direct_{subscription}.stream'
        state = f'FROM {stream} JOIN pg_replication_slots USING (slot_name)'
        self.wait(f'''SELECT published_lsn=coalesce(replay_lsn,published_lsn)
            AND published_lsn=confirmed_flush_lsn {state}''', 't')
        self.evidence['final_feedback'] = self.value(f'''SELECT published_lsn,
            coalesce(replay_lsn,published_lsn), confirmed_flush_lsn {state}''')
        if self.delete_while_held:
            self.check('both retained readers see exact old rows after physical deletion',
                       self.evidence['reads_after_deletion'], {name: wanted for name in readers})


def main():
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--delete-while-held', action='store_true',
                        help='force physical deletion before releasing the retained readers')
    args = parser.parse_args()
    override = {**STOCK_OVERRIDE, 'services': {**STOCK_OVERRIDE['services'], 'pgduck': {
        # Uncached reads expose missing objects even if the reader has already read them.
        'command': ['--unix_socket_directory', '/var/run/pgduck', '--port', '5332',
                    '--memory_limit', '1GB', '--init_file_path', '/push/pgduck.sql']}}}
    with TemporaryDirectory(prefix='lake-stock-expiry-') as directory:
        path = Path(directory) / 'compose.json'
        path.write_text(json.dumps(override))
        fixture = ManagedStockExpiry(path, args.delete_while_held)
        fixture.evidence['compose_override'] = override
        return fixture.run()


if __name__ == '__main__':
    sys.exit(main())
