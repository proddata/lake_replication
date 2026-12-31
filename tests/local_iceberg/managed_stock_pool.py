#!/usr/bin/env python3
"""Check stock Iceberg readers through a single-server PgBouncer transaction pool."""
from contextlib import closing, contextmanager
import json
import os
from pathlib import Path
import secrets
import sys
import tarfile
from tempfile import TemporaryDirectory

from managed_stock_reader import ManagedStockReader, STOCK_OVERRIDE, EPOCH_QUERIES, Session


POOL = """[databases]
capture = host=127.0.0.1 port=5432 dbname=capture
[pgbouncer]
listen_addr = 127.0.0.1
listen_port = 6432
unix_socket_dir =
auth_type = scram-sha-256
auth_file = /tmp/readers
pool_mode = transaction
default_pool_size = 1
server_reset_query = DISCARD ALL
server_reset_query_always = 1
query_wait_timeout = 15
"""


class PoolReader(ManagedStockReader):
    def configure_reader(self):
        with tarfile.open(self.archive) as bundle:
            def packaged(name):
                member, = [m for m in bundle if m.isfile() and m.name.endswith('/' + name)]
                with bundle.extractfile(member) as source:
                    return source.read().decode()
            script = packaged('STOCK_READER.sql')
            monitor = packaged('check-native.py')

        self.sql("""CREATE ROLE reader_admin LOGIN CREATEROLE;
            GRANT stock_reader TO reader_admin WITH ADMIN OPTION, INHERIT FALSE;
            GRANT lake_replication_admin TO reader_admin;
            SELECT lake_replication.set_native_filesystem_limits(1,1)""")

        def run(label, login, configure=False, timeout=60, error=None):
            args = self.sql_args()
            args[args.index('-U') + 1] = login
            result = self.command(args + ['-v', 'reader_login=stock_reader', '-v', 'mirror_schema=iceberg_mirror',
                                          '-v', 'mirror_table=a', '-v', f'timeout_seconds={timeout}']
                                  + (['-v', 'configure=on'] if configure else []), input=script, required=False)
            if error is not None:
                self.check(label, result.returncode != 0 and error in result.stderr, True)
            else:
                if result.returncode:
                    raise RuntimeError(result.stderr)
                message = 'Reader defaults configured' if configure else 'Stock reader verification passed'
                self.check(label, message in result.stdout, True)

        mismatch = 'connect directly as the reader'
        run('reject unconfigured login', 'stock_reader', error=mismatch)
        self.sql('GRANT UPDATE(note) ON iceberg_mirror.a TO stock_reader')
        run('reject column writer', 'reader_admin', True, error='expected a restricted reader')
        self.sql('REVOKE UPDATE(note) ON iceberg_mirror.a FROM stock_reader')
        run('reject disabled timeout', 'reader_admin', True, timeout=0, error='timeout_seconds must')
        run('non-superuser sets database defaults', 'reader_admin', True)
        run('verify mirror read on reconnect', 'stock_reader')
        run('reject wrong timeout', 'stock_reader', timeout=61, error=mismatch)
        run('reject administrator session', 'reader_admin', error=mismatch)

        def sample(budget, *options):
            result = self.command(self.compose + ['exec', '-T', '-u', 'postgres', '-e', 'PGDATABASE=capture',
                '-e', 'PGUSER=reader_admin', 'postgres', 'python3', '-', '--check-schema', '--expect',
                'managed_native', '--max-reader-seconds', str(budget), *options], input=monitor, required=False)
            report = json.loads(result.stdout)
            if 'reader_retention' not in report:
                raise RuntimeError(report)
            return result.returncode, report

        for budget, expected in ((90, 'ok'), (864000, 'critical')):
            code, report = sample(budget)
            self.check(f'retention for {budget}s budget', report['reader_retention'],
                       dict(max_reader_seconds=budget, orphan_retention_seconds=864000, status=expected))
            self.check(f'monitor exit for {budget}s budget', code in
                       ((0, 1) if expected == 'ok' else (2,)), True)

        def activity(label, budget, expected, login='stock_reader'):
            code, report = sample(budget, '--reader-login', login)
            row = report['reader_activity']
            self.check(label, row['status'], expected)
            self.check(label + ' exit', code in {'ok': (0, 1), 'unknown': (3,), 'critical': (2,)}[expected], True)
            return row

        activity('missing login is unknown', 90, 'unknown', 'absent_reader')
        idle = activity('disconnected reader is healthy', 90, 'ok')
        self.check('no open reader transactions', idle['open_transactions'], 0)
        args = self.sql_args()
        args[args.index('-U') + 1] = 'stock_reader'
        with closing(Session(args)) as reader:
            reader.query('BEGIN; SELECT 1 FROM iceberg_mirror.a LIMIT 1')
            hidden = activity('hidden transaction is unknown', 90, 'unknown')
            self.check('one session lacks visibility', hidden['unobservable_sessions'], 1)
            self.sql('GRANT pg_read_all_stats TO reader_admin')
            try:
                visible = activity('idle reader inside budget', 90, 'ok')
                self.check('one open reader transaction', visible['open_transactions'], 1)
                self.wait("""SELECT count(*) FROM pg_stat_activity WHERE usename='stock_reader'
                    AND state='idle in transaction' AND now()-xact_start >= interval '1 second'""", '1')
                overdue = activity('idle transaction exceeds budget', 1, 'critical')
                self.check('reader age includes idle time', overdue['oldest_seconds'] >= 1, True)
                reader.query('COMMIT')
                activity('reader recovers after commit', 1, 'ok')
            finally:
                self.sql('REVOKE pg_read_all_stats FROM reader_admin')

    @contextmanager
    def pool(self):
        image = os.environ['LAKE_PGBOUNCER_IMAGE']
        image_id = self.command(['docker', 'image', 'inspect', '--format', '{{.Id}}', image]).stdout.strip()
        self.evidence.update(pool_image=image_id, pool_settings=POOL)
        password = secrets.token_hex(24)
        self.sql(f"""
            SET password_encryption='scram-sha-256';
            ALTER ROLE stock_reader PASSWORD '{password}';
        """)
        self.command(self.compose + ['exec', '-T', '-u', 'postgres', 'postgres', 'sh', '-ec', '''
            sed -i '1i host capture stock_reader 127.0.0.1/32 scram-sha-256' "$PGDATA/pg_hba.conf"
            pg_ctl reload -D "$PGDATA"
        '''])
        self.wait("SELECT auth_method FROM pg_hba_file_rules WHERE line_number=1", 'scram-sha-256')
        postgres = self.command(self.compose + ['ps', '-q', 'postgres']).stdout.strip()
        pool = self.command(['docker', 'run', '-d', '--network', 'container:' + postgres,
                             '--entrypoint', 'sh', image_id, '-ec', '''
            until test -s /tmp/ready; do sleep 0.1; done
            exec pgbouncer /tmp/pool.ini
        ''']).stdout.strip()
        try:
            run = ['docker', 'exec', '-i', pool]
            self.evidence['pool_version'] = self.command(run + ['pgbouncer', '--version']).stdout
            self.command(run + ['sh', '-ec', '''
                umask 077
                read -r pass
                printf '"stock_reader" "%s"\\n' "$pass" >/tmp/readers
                printf '127.0.0.1:6432:capture:stock_reader:%s\\n' "$pass" >/tmp/pass
                cat >/tmp/pool.ini
                echo yes >/tmp/ready
                for attempt in $(seq 1 50); do
                    PGPASSFILE=/tmp/pass psql -Xw -h 127.0.0.1 -p 6432 -U stock_reader -d capture -c 'SELECT 1' && exit 0
                    sleep 0.2
                done
                exit 1
            '''], input=password + '\n' + POOL)
            yield run + ['env', 'PGPASSFILE=/tmp/pass', 'psql', '-XwqAt', '-v', 'ON_ERROR_STOP=1',
                         '-h', '127.0.0.1', '-p', '6432', '-d', 'capture', '-U', 'stock_reader']
        finally:
            self.command(['docker', 'rm', '-f', pool])

    def exercise(self):
        self.evidence.update(scope=__doc__, unqualified=['hosted pool configuration', 'long-term retention'])
        self.install()
        sub = self.setup()
        self.configure_reader()
        with self.pool() as args, closing(Session(args)) as first, closing(Session(args)) as second:
            defaults = 'SHOW transaction_isolation; SHOW transaction_read_only'
            begin = 'BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; '
            for i, client in enumerate((first, second)):
                self.check(f'fresh client {i} inherits reader defaults', client.query('BEGIN; ' + defaults + '; COMMIT'),
                           ['repeatable read', 'on'])
            # PgBouncer can restore client-specific parameters after DISCARD ALL.
            # Observe that behavior separately, then pin every transaction.
            first.query("BEGIN; SET default_transaction_isolation='read committed'; "
                        "SET default_transaction_read_only=off; COMMIT")
            self.evidence['after_session_change'] = {
                'other_client': second.query('BEGIN; ' + defaults + '; COMMIT'),
                'original_client': first.query('BEGIN; ' + defaults + '; COMMIT'),
            }
            pid = None
            for epoch in range(1, self.epochs + 1):
                reader, next_reader = (first, second) if epoch % 2 else (second, first)
                current, = reader.query(begin + 'SELECT pg_backend_pid()')
                pid = pid or current
                self.check(f'epoch {epoch} uses one PostgreSQL server', current, pid)
                self.check(f'epoch {epoch} uses the requested read-only snapshot',
                           reader.query("SELECT session_user; SHOW transaction_isolation; SHOW transaction_read_only"),
                           ['stock_reader', 'repeatable read', 'on'])
                reader.query('SET LOCAL pg_lake_table.enable_full_query_pushdown=off')
                self.check(f'epoch {epoch} pins the old heap version',
                           reader.query('SELECT id FROM public.a'), [str(epoch - 1)])
                self.sql(f'BEGIN; UPDATE a SET id={epoch}; UPDATE b SET id={epoch}; COMMIT')
                self.wait(EPOCH_QUERIES['subquery'], f'{epoch}|{epoch}')
                for kind, sql in EPOCH_QUERIES.items():
                    self.check(f'{kind} retains epoch {epoch - 1}', reader.query(sql), [f'{epoch-1}|{epoch-1}'])
                reader.query("SET default_transaction_isolation='read committed'; SET default_transaction_read_only=off; COMMIT")
                self.check(f'next client sees epoch {epoch} with explicit transaction settings',
                           next_reader.query(begin + 'SELECT pg_backend_pid(); SHOW transaction_isolation; '
                                             'SHOW transaction_read_only; ' + EPOCH_QUERIES['subquery'] + '; COMMIT'),
                           [pid, 'repeatable read', 'on', f'{epoch}|{epoch}'])
        self.wait(f"""SELECT confirmed_flush_lsn=replay_lsn AND replay_lsn=published_lsn
            FROM lake_direct_{sub}.stream JOIN pg_replication_slots USING(slot_name)""", 't')
        self.equal()


if __name__ == '__main__':
    with TemporaryDirectory(prefix='stock-reader-pool-') as directory:
        override = Path(directory) / 'compose.json'
        override.write_text(json.dumps(STOCK_OVERRIDE))
        sys.exit(PoolReader(override, 4, False).run())
