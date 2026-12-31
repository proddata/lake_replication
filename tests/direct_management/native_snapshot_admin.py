"""Delegated logins for the disposable installed snapshot fixture."""
from contextlib import ExitStack, contextmanager
import os
from pathlib import Path
import re
import secrets
import stat
import subprocess
import tempfile
import time

from native_snapshot_iceberg_activation import escaped_conninfo


def replace_hba(path, content):
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=f'.{path.name}.', delete=False) as temporary:
        replacement = Path(temporary.name)
        try:
            os.fchmod(temporary.fileno(), stat.S_IMODE(path.stat().st_mode))
            temporary.write(content)
            temporary.flush()
            os.replace(replacement, path)
        finally:
            replacement.unlink(missing_ok=True)


def set_source_password(psql, source, password):
    # psql encrypts the password with libpq. Its prompts read from the pipe
    # because the subprocess has no controlling terminal.
    result = subprocess.run(
        psql + ['-c', """BEGIN;
             SET LOCAL password_encryption='scram-sha-256';
             SET LOCAL log_statement='none';
             SET LOCAL log_min_error_statement='panic';
             SET LOCAL log_min_duration_statement=-1;
             SET LOCAL log_min_duration_sample=-1;
             SET LOCAL log_transaction_sample_rate=0;
             SET LOCAL log_duration=off""",
                '-c', f'\\password {source}', '-c', 'COMMIT'],
        input=f'{password}\n{password}\n', text=True, capture_output=True,
        start_new_session=True, timeout=15,
    )
    if result.returncode:
        raise RuntimeError('could not set the fixture source password')


def verify_source_authentication(database, port, source, password):
    conninfo = (
        f'host=127.0.0.1 port={int(port)} dbname={escaped_conninfo(database)} user={source} '
        'sslmode=disable gssencmode=disable connect_timeout=2 passfile=/dev/null'
    )
    command = ['psql', '-XAtqw', '--dbname', conninfo, '-c', 'SELECT session_user']
    env = {name: value for name, value in os.environ.items() if not name.startswith('PG')}
    env['LC_ALL'] = 'C'
    deadline = time.monotonic() + 10
    while True:
        result = subprocess.run(command, env=env, text=True, capture_output=True, timeout=5)
        if result.returncode and 'no password supplied' in result.stderr:
            break
        if time.monotonic() >= deadline:
            raise RuntimeError('the fixture source connection did not require a password after HBA reload')
        time.sleep(0.1)
    result = subprocess.run(command, env=dict(env, PGPASSWORD=password),
                            text=True, capture_output=True, timeout=5)
    if result.returncode or result.stdout.strip() != source:
        raise RuntimeError('SCRAM authentication failed for the fixture source login')


@contextmanager
def delegated_login(control, schema):
    """Provide the subscription administrator and authenticated source identities."""
    if re.fullmatch(r'[a-z_][a-z0-9_]{0,55}', schema) is None:
        raise ValueError('invalid schema name for delegated fixture roles')
    admin, source = schema + '_admin', schema + '_source'
    database, port, hba_file = control.query('SELECT current_database(); SHOW port; SHOW hba_file')
    if '\r' in database or '\n' in database:
        raise ValueError('invalid fixture database name for an HBA rule')
    hba = Path(hba_file).resolve(strict=True)
    original_hba = hba.read_bytes()
    hba_database = '"' + database.replace('"', '""') + '"'
    rule = f'host {hba_database} {source} 127.0.0.1/32 scram-sha-256\n'.encode()
    psql = list(control.process.args)
    password = 'lake_fixture_scram_' + secrets.token_urlsafe(32)

    def drop_roles():
        subprocess.run(psql + ['-c', f'DROP OWNED BY {admin}, {source}; DROP ROLE {admin}, {source}'],
                       check=True, timeout=15)

    def restore_hba():
        replace_hba(hba, original_hba)
        result = subprocess.run(psql + ['-c', 'SELECT pg_reload_conf()'],
                                text=True, capture_output=True, check=True, timeout=15)
        if result.stdout.strip() != 't':
            raise RuntimeError('could not reload the restored fixture HBA')

    with ExitStack() as cleanup:
        control.query(f'''BEGIN;
            CREATE ROLE {admin} LOGIN NOSUPERUSER IN ROLE lake_replication_native_operator;
            CREATE ROLE {source} LOGIN NOSUPERUSER REPLICATION;
            GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system(),
                pg_catalog.pg_control_checkpoint() TO {source};
            COMMIT''')
        cleanup.callback(drop_roles)
        set_source_password(psql, source, password)
        cleanup.callback(restore_hba)
        replace_hba(hba, rule + original_hba)
        if control.query(f"""SELECT EXISTS (SELECT FROM pg_hba_file_rules
            WHERE rule_number=1 AND type='host' AND database=ARRAY[current_database()::text]
              AND user_name=ARRAY['{source}'] AND address='127.0.0.1' AND netmask='255.255.255.255'
              AND auth_method='scram-sha-256')
            AND NOT EXISTS (SELECT FROM pg_hba_file_rules WHERE error IS NOT NULL)""") != ['t']:
            raise RuntimeError('invalid fixture HBA after installing the source rule')
        if control.query('SELECT pg_reload_conf()') != ['t']:
            raise RuntimeError('could not reload the fixture HBA')
        verify_source_authentication(database, port, source, password)
        yield admin, source, password
