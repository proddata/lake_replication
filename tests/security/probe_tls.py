#!/usr/bin/env python3
"""Exercise native discovery, worker TLS policy, and cleanup in disposable PG18."""
import argparse
from contextlib import contextmanager
import os
from pathlib import Path
import secrets
import selectors
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]


def run(args, **kwargs):
    kwargs.setdefault('timeout', 120)
    return subprocess.run(args, cwd=ROOT, check=True, text=True, **kwargs)


def literal(value):
    return "E'" + value.replace('\\', '\\\\').replace("'", "''") + "'"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--image', required=True, help='cached pg_lake destination image with build tools')
    args = parser.parse_args()
    name = 'lake-tls-security-' + secrets.token_hex(6)

    def psql(user):
        return ['docker', 'exec', '-i', name, 'psql', '-XAt',
                '-v', 'ON_ERROR_STOP=1', '-h', '127.0.0.1', '-U', user, '-d', 'postgres']

    def sql(statement, succeeds=True, user='postgres'):
        result = subprocess.run(psql(user),
                                input='\\set VERBOSITY verbose\n' + statement,
                                text=True, capture_output=True, timeout=30)
        if succeeds and result.returncode:
            raise RuntimeError(result.stderr)
        if not succeeds:
            assert result.returncode, 'unexpectedly accepted SQL statement'
            return result
        return result.stdout.strip()

    def create(sub, connection, worker=None):
        worker_option = f', lake_journal_worker={literal(worker)}' if worker is not None else ''
        return (f'BEGIN; CREATE SUBSCRIPTION {sub} CONNECTION {literal(connection)} '
                "PUBLICATION tls_pub WITH(lake_target='iceberg', lake_publication_mode='journaled', "
                f"create_slot=false{worker_option}); "
                "UPDATE lake_replication.worker_launch_config SET desired_state='stopped' "
                f"WHERE subscription_id=(SELECT subscription_id FROM lake_replication.subscriptions WHERE subscription_name='{sub}'); COMMIT;")

    def subscription_id(sub):
        return sql(f'SELECT subscription_id FROM lake_replication.subscriptions WHERE subscription_name={literal(sub)}')

    def assert_credential_denial(user, subscription, prefix=''):
        for getter in ('source_credentials', 'source_tls_settings'):
            result = sql(f'{prefix} SELECT * FROM lake_replication.{getter}({subscription})',
                         succeeds=False, user=user)
            assert '42501:' in result.stderr, result.stderr

    @contextmanager
    def held_credential_reader(user, subscription):
        with subprocess.Popen(psql(user) + ['-q'], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, text=True) as reader:
            try:
                reader.stdin.write(f'''BEGIN;
                    SELECT count(*) AS credential_rows
                    FROM lake_replication.source_credentials({subscription}) \\gset
                    \\echo :credential_rows
                ''')
                reader.stdin.flush()
                with selectors.DefaultSelector() as selector:
                    selector.register(reader.stdout, selectors.EVENT_READ)
                    assert selector.select(timeout=5), 'credential reader did not become ready'
                    assert reader.stdout.readline().strip() == '1', 'credential lookup did not return a row'
                yield
                _, error = reader.communicate('ROLLBACK;\n', timeout=5)
                assert reader.returncode == 0, error
            finally:
                if reader.poll() is None:
                    reader.kill()

    def assert_admin_busy(statement):
        result = sql("SET statement_timeout='3s'; " + statement, succeeds=False)
        assert '55P03:' in result.stderr, result.stderr
        assert 'End any open credential-read transaction' in result.stderr, result.stderr

    base = 'host=source.test hostaddr=127.0.0.1 port=5432 dbname=postgres user=postgres'
    good = base + ' sslmode=verify-full sslrootcert=/tmp/tls-certs/ca.crt'
    bad_connections = [
        base + ' sslrootcert=/tmp/tls-certs/wrong.crt',
        good.replace('host=source.test', 'host=wrong.test'),
        good.replace('port=5432', 'port=5433'),
    ]
    try:
        run(['docker', 'run', '--pull=never', '--rm', '-d', '--name', name,
             '--entrypoint', '/bin/bash',
             '--mount', f'type=bind,src={ROOT},dst=/input,readonly',
             '-p', '127.0.0.1::5432', '-p', '127.0.0.1::5433', args.image,
             '/input/tests/security/tls-entrypoint.sh'], capture_output=True)
        deadline = time.monotonic() + 50
        while True:
            ready = subprocess.run(['docker', 'exec', name, 'pg_isready',
                                    '-h', '127.0.0.1', '-U', 'postgres'],
                                   capture_output=True, timeout=5)
            if ready.returncode == 0:
                break
            if time.monotonic() > deadline:
                raise RuntimeError('TLS fixture did not become ready')
            time.sleep(.2)
        sql('CREATE EXTENSION pg_lake CASCADE; CREATE EXTENSION dblink; CREATE EXTENSION lake_replication; '
            'CREATE TABLE tls_items(id bigint PRIMARY KEY); CREATE PUBLICATION tls_pub FOR TABLE tls_items;')
        for mode in ('prefer', 'allow', 'require', 'verify-ca'):
            sql(create('bad_mode', base + ' sslmode=' + mode), succeeds=False)
        sql(create('missing_ca', base), succeeds=False)
        sql(create('relative_ca', base + ' sslrootcert=relative.crt'), succeeds=False)
        sql(create('redirected_loopback', 'host=localhost hostaddr=192.0.2.1 dbname=postgres'), succeeds=False)
        for connection in ('host=/tmp dbname=postgres', 'host=source.test service=hidden', 'host=a,b'):
            sql(create('implicit_policy', connection), succeeds=False)
        for connection in bad_connections:
            sql(create('bad_certificate', connection), succeeds=False)
        assert sql('SELECT count(*) FROM lake_replication.subscriptions') == '0'
        print('PASS discovery rejects weak modes, missing trust, bad CA, wrong hostname, and plaintext', flush=True)

        for index, connection in enumerate([
            'host=127.0.0.1 port=5432 dbname=postgres user=postgres',
            base + ' sslmode=disable',
        ]):
            sub = f'plaintext_lab_{index}'
            sql(create(sub, connection))
            assert sql("SELECT (lake_replication.source_tls_settings(subscription_id))[1] "
                       f"FROM lake_replication.subscriptions WHERE subscription_name='{sub}'") == 'disable'
            sql(f'DROP SUBSCRIPTION {sub}')

        sql("SELECT pg_create_logical_replication_slot('tls_good','pgoutput')")
        # URI input and default remote verify-full both exercise serialization.
        uri = ('postgresql://postgres@source.test:5432/postgres?hostaddr=127.0.0.1'
               '&sslrootcert=%2Ftmp%2Ftls-certs%2Fca.crt')
        sql("""CREATE ROLE policy_reader_a LOGIN IN ROLE lake_replication_worker;
               CREATE ROLE policy_reader_b LOGIN IN ROLE lake_replication_worker;
               CREATE ROLE no_policy LOGIN IN ROLE pg_read_all_data;
               GRANT policy_reader_b TO policy_reader_a WITH SET TRUE;""")
        result = sql(create('tls_invalid', uri, 'no_policy'), succeeds=False)
        assert '22023:' in result.stderr and not subscription_id('tls_invalid')
        sql(create('tls_good', uri, 'policy_reader_a'))
        sql(create('tls_other', uri + '&password=fixture-other', 'policy_reader_b'))
        subscription = subscription_id('tls_good')
        other = subscription_id('tls_other')
        assert sql(f"SELECT array_to_string(lake_replication.source_tls_settings({subscription}),'|')",
                   user='policy_reader_a') == 'verify-full|/tmp/tls-certs/ca.crt|source.test'
        assert sql(f"SELECT source_user FROM lake_replication.source_credentials({subscription})",
                   user='policy_reader_a') == 'postgres'
        assert sql(f"SELECT source_password FROM lake_replication.source_credentials({other})",
                   user='policy_reader_b') == 'fixture-other'
        assert sql(f"SELECT (lake_replication.source_tls_settings({other}))[1]",
                   user='policy_reader_b') == 'verify-full'
        assert_credential_denial('policy_reader_a', other)
        assert_credential_denial('policy_reader_b', subscription)
        assert_credential_denial('postgres', subscription)
        switched_role = (f"SET ROLE policy_reader_b; SET lake_replication.worker_subscription='{other}';")
        assert sql(switched_role + ' SELECT current_user,session_user',
                   user='policy_reader_a').splitlines()[-1] == 'policy_reader_b|policy_reader_a'
        assert_credential_denial('policy_reader_a', other, switched_role)
        assert_credential_denial('policy_reader_a', other, 'SET SESSION AUTHORIZATION policy_reader_b;')
        assert '42501:' in sql(f'SELECT lake_replication.read_source_tls_policy({subscription})',
                                 user='policy_reader_a', succeeds=False).stderr
        assert_credential_denial('no_policy', subscription)
        sql("GRANT USAGE ON SCHEMA lake_replication TO no_policy")
        assert sql('SELECT count(*) FROM lake_replication.source_connections', user='no_policy') == '0'
        result = sql("BEGIN; ALTER SUBSCRIPTION tls_good ENABLE; "
                     "ALTER SUBSCRIPTION tls_good SET (lake_journal_worker='policy_reader_b'); COMMIT;",
                     succeeds=False)
        assert '55000:' in result.stderr, result.stderr
        reassign = ("ALTER SUBSCRIPTION tls_good SET (lake_journal_worker='policy_reader_b', "
                    "lake_credential_file='/tmp/new-policy.env')")
        revoke = "ALTER SUBSCRIPTION tls_good SET (lake_journal_worker='')"
        disable = 'ALTER SUBSCRIPTION tls_good DISABLE'
        with held_credential_reader('policy_reader_a', subscription):
            assert_admin_busy(disable)
            assert_admin_busy(reassign)
            assert_admin_busy('DROP SUBSCRIPTION tls_good')
        sql(disable)
        sql(reassign)
        assert_credential_denial('policy_reader_a', subscription)
        assert sql(f'SELECT count(*) FROM lake_replication.source_credentials({subscription})',
                   user='policy_reader_b') == '1'
        assert sql(f'SELECT (lake_replication.source_tls_settings({subscription}))[1]',
                   user='policy_reader_b') == 'verify-full'
        sql('REVOKE lake_replication_worker FROM policy_reader_b')
        assert_credential_denial('policy_reader_b', subscription)
        sql('GRANT lake_replication_worker TO policy_reader_b')
        with held_credential_reader('policy_reader_b', subscription):
            assert_admin_busy(revoke)
        sql(revoke)
        assert_credential_denial('policy_reader_b', subscription)
        sql("DROP ROLE policy_reader_b; CREATE ROLE policy_reader_b LOGIN IN ROLE lake_replication_worker")
        assert_credential_denial('policy_reader_b', other)
        sql('DROP SUBSCRIPTION tls_other')
        assert_credential_denial('policy_reader_b', other)
        print('PASS scoped credential and TLS reads, identity, reassignment, and revocation', flush=True)
        native = sql("""
            BEGIN;
            CREATE ROLE native_policy_reader LOGIN;
            CREATE SUBSCRIPTION tls_native
                CONNECTION 'host=127.0.0.1 port=5432 dbname=postgres user=postgres sslmode=disable'
                PUBLICATION tls_pub WITH (lake_target='iceberg',
                    lake_native_worker='native_policy_reader', lake_target_schema='native_tls_mirror');
            UPDATE lake_replication.native_registration SET slot_state='ready'
                WHERE slot_name='tls_native' RETURNING subscription_id, generation \\gset
            SET SESSION AUTHORIZATION native_policy_reader;
            SELECT source_user, tls_mode FROM lake_replication.native_source_credentials(
                :subscription_id, :generation);
            RESET SESSION AUTHORIZATION;
            ROLLBACK;
        """)
        assert 'postgres|disable' in native.splitlines(), native
        print('PASS generation-admitted native workers retain credential and TLS access', flush=True)
        sql("ALTER SUBSCRIPTION tls_good SET (lake_journal_worker='policy_reader_a')")
        with tempfile.TemporaryDirectory(prefix='lake-public-ca-') as temp:
            for filename in ('ca.crt', 'wrong.crt'):
                run(['docker', 'cp', f'{name}:/tmp/tls-certs/{filename}', str(Path(temp) / filename)], capture_output=True)
            tls_address = run(['docker', 'port', name, '5432/tcp'], capture_output=True).stdout.strip()
            plain_address = run(['docker', 'port', name, '5433/tcp'], capture_output=True).stdout.strip()
            environment = os.environ | {
                'LAKE_SQL_TEST_ADDRESS': tls_address, 'LAKE_TEST_PLAIN_ADDRESS': plain_address,
                'LAKE_SQL_TEST_USER': 'policy_reader_a',
                'LAKE_LOAD_SOURCE_CREDENTIALS': '1', 'LAKE_SUBSCRIPTION_ID': subscription,
                'LAKE_TEST_CA_FILE': str(Path(temp) / 'ca.crt'),
                'LAKE_TEST_BAD_CA_FILE': str(Path(temp) / 'wrong.crt'),
                'LAKE_SOURCE_TLS_MODE': 'disable', 'LAKE_SOURCE_TLS_SERVER_NAME': 'wrong.test',
                'LAKE_SOURCE_TLS_ROOT_CERT': '/intentionally-wrong-ca',
            }
            run(['cargo', 'test', '--offline', '--test', 'source_tls', '--', '--ignored'], env=environment)
        sql('DROP SUBSCRIPTION tls_good')
        assert sql("SELECT count(*) FROM pg_replication_slots WHERE slot_name='tls_good'") == '0'
        print('PASS verified URI discovery, worker policy, access controls, and native slot cleanup', flush=True)

        for index, connection in enumerate(bad_connections):
            sub = f'tls_cleanup_{index}'
            sql(f"SELECT pg_create_logical_replication_slot('{sub}','pgoutput')")
            sql(create(sub, good))
            sql(f'UPDATE lake_replication.source_connections SET conninfo={literal(connection)} '
                f"WHERE subscription_id=(SELECT subscription_id FROM lake_replication.subscriptions WHERE subscription_name='{sub}')")
            sql(f'DROP SUBSCRIPTION {sub}')
            assert sql(f"SELECT count(*) FROM pg_replication_slots WHERE slot_name='{sub}'") == '1'
            sql(f"SELECT pg_drop_replication_slot('{sub}')")
        print('PASS cleanup refuses bad CA, wrong hostname, and plaintext without dropping source slots', flush=True)
    except BaseException:
        subprocess.run(['docker', 'logs', '--tail', '45', name], timeout=15)
        raise
    finally:
        subprocess.run(['docker', 'rm', '-f', name], capture_output=True, timeout=15)


if __name__ == '__main__':
    main()
