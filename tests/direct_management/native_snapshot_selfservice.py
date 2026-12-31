#!/usr/bin/env python3
"""Exercise file-free native resumable copy as an installed replication administrator."""

import argparse
from contextlib import ExitStack, contextmanager
import json
import os
from pathlib import Path
import secrets
import subprocess
import time
import uuid

from native_snapshot_admin import delegated_login, replace_hba, set_source_password, verify_source_authentication
from native_snapshot_iceberg_activation import managed_position
from native_snapshot_installed_activation import (
    Session,
    blocked_copier,
    escaped_conninfo,
    install_copier_pause,
    sql_literal,
    wait_for_cdc,
    wait_until,
)
from native_snapshot_mixed import cleanup, cleanup_objects, compare_current_rows, exact_rows
from native_snapshot_optin import ACTIVATIONS, KEEPERS, PAGE_SIZE, SCHEMA

PROGRESS = f'{SCHEMA}.native_snapshot_copy_progress'
RECEIPTS = f'{SCHEMA}.native_snapshot_chunk_receipts'
RESERVATIONS = f'{SCHEMA}.native_snapshot_reservations'


def admin_sql(psql, statement, *, passwords, sqlstate=None, message=None):
    # Pass password-bearing SQL on stdin and redact diagnostics before reporting.
    result = subprocess.run(psql, input=statement + ';\n', text=True, capture_output=True, timeout=90)
    expected_code = 3 if sqlstate else 0
    expected_error = f' {sqlstate}:' if sqlstate else None
    if (result.returncode != expected_code or (expected_error and expected_error not in result.stderr)
            or (message and message not in result.stderr)):
        detail = result.stderr
        for password in passwords:
            detail = detail.replace(password, '[redacted]')
        raise AssertionError(f'administrator SQL returned {result.returncode}, expected {expected_code}'
                             f' with SQLSTATE {sqlstate}\n{detail}')


@contextmanager
def worker_scram(control, database, port, worker, password):
    hba = Path(control.query('SHOW hba_file')[0]).resolve(strict=True)
    original = hba.read_bytes()
    hba_database = '"' + database.replace('"', '""') + '"'
    rule = f'host {hba_database} {worker} 127.0.0.1/32 scram-sha-256\n'.encode()
    replace_hba(hba, rule + original)
    try:
        assert control.query('SELECT pg_reload_conf()') == ['t']
        verify_source_authentication(database, port, worker, password)
        yield
    finally:
        replace_hba(hba, original)
        assert control.query('SELECT pg_reload_conf()') == ['t']


def verify_retired_password(loopback, worker, password):
    conninfo = f'{loopback} user={worker} gssencmode=disable connect_timeout=2 passfile=/dev/null'
    env = {name: value for name, value in os.environ.items() if not name.startswith('PG')}
    result = subprocess.run(['psql', '-XAtqw', '--dbname', conninfo, '-c', 'SELECT session_user'],
                            env=dict(env, LC_ALL='C', PGPASSWORD=password),
                            text=True, capture_output=True, timeout=5)
    assert result.returncode and 'password authentication failed' in result.stderr, (
        'the retired worker password was not rejected by SCRAM')


def verify_processes(control, sub, generation, passwords, phases):
    deadline = time.monotonic() + 150
    observed = set()
    encoded_passwords = tuple(password.encode() for password in passwords)
    binding = {f'LAKE_SUBSCRIPTION_ID={sub}'.encode(), f'LAKE_CONFIG_GENERATION={generation}'.encode()}
    while not phases <= observed:
        rows = control.query(f'''SELECT supervisor_pid FROM {SCHEMA}.service_status
            WHERE subscription_id={sub} AND supervisor_pid>1''')
        for pid in rows:
            supervisor = Path('/proc') / pid
            try:
                children = (supervisor / 'task' / pid / 'children').read_text().split()
            except (FileNotFoundError, ProcessLookupError):
                continue
            for process in (supervisor, *(Path('/proc') / child for child in children)):
                try:
                    binary = (process / 'exe').readlink().name
                    environment = (process / 'environ').read_bytes()
                    arguments = (process / 'cmdline').read_bytes()
                except (FileNotFoundError, ProcessLookupError):
                    continue
                if not binding <= set(environment.split(b'\0')):
                    continue
                assert all(secret not in environment and secret not in arguments for secret in encoded_passwords), (
                    f'fixture password present in managed {binary} process')
                assert b'LAKE_CREDENTIAL_FILE=' not in environment, f'credential file in managed {binary} process'
                observed.add(binary)
        if phases <= observed:
            break
        if time.monotonic() >= deadline:
            raise AssertionError(f'missing managed processes {sorted(phases - observed)}')
        time.sleep(0.05)
    return sorted(observed)


def parked_query(sub):
    return f'''SELECT NOT n.running AND NOT r.active AND l.desired_state='stopped'
        AND s.desired_state='stopped' AND s.state='stopped' AND s.supervisor_pid IS NULL
        AND NOT EXISTS (SELECT FROM pg_stat_activity
            WHERE datname=current_database() AND backend_type='lake_replication supervisor')
        FROM {SCHEMA}.native_registration n
        JOIN {SCHEMA}.worker_launch_config l USING (subscription_id)
        JOIN {SCHEMA}.service_status s USING (subscription_id)
        JOIN pg_replication_slots r ON r.slot_name=n.slot_name
        WHERE n.subscription_id={sub}'''


def observe_parked(control, parked, verify):
    naptime, = map(int, control.query('SHOW lake_replication.launcher_naptime_ms'))
    deadline = time.monotonic() + 3 * naptime / 1000
    while True:
        assert control.query(parked) == ['t'], 'regrant restarted the subscription without ENABLE'
        verify()
        if time.monotonic() >= deadline:
            return
        time.sleep(0.1)


@contextmanager
def pause_initial_snapshot(control, schema, source):
    source_oid, = map(int, control.query(f"SELECT '{source}'::regclass::oid"))
    # Use the source OID as the fixture lock key so the gate can be installed
    # before CREATE launches the worker and assigns a subscription ID.
    install_copier_pause(control, schema, source_oid, 1, source_oid=source_oid)
    lock = f'1818321766,{source_oid}'
    control.query(f'SELECT pg_advisory_lock({lock})')
    try:
        yield lock
    finally:
        control.query(f'SELECT pg_advisory_unlock({lock}); DROP TRIGGER pause_copier ON {RECEIPTS}')


def revoke_initial_snapshot(control, operator, admin_psql, passwords, admin, worker, slot,
                            sub, generation, source, mirror, lock):
    blocked = blocked_copier(worker, slot, sub, generation)
    wait_until(control, f'SELECT EXISTS ({blocked})', timeout=60)
    attempt, copier, boundary, snapshot = control.query(blocked)[0].split('|')
    attempt, copier = int(attempt), int(copier)
    stage, temporary, guard, exporter = control.query(f'''SELECT p.stage_name,r.exporter_slot,
        r.guard_pid,r.exporter_pid FROM {PROGRESS} p JOIN {RESERVATIONS} r USING (attempt_id)
        WHERE p.attempt_id={attempt} AND p.staged_rows={PAGE_SIZE} AND p.next_chunk=1 AND NOT p.complete''')[0].split('|')
    supervisor, = control.query(f'''SELECT supervisor_pid FROM {SCHEMA}.service_status
        WHERE subscription_id={sub} AND supervisor_pid>1''')
    assert Path('/proc', supervisor).is_dir()
    assert control.query(f'SELECT count(*) FROM {SCHEMA}.{stage}') == [str(PAGE_SIZE)]

    charge, = operator.query(f'SELECT staged_bytes FROM {SCHEMA}.native_staging_budget')
    assert int(charge) > 0
    assert control.query(f'SELECT sum(staged_bytes) FROM {PROGRESS}') == [charge]
    feedback = f'''SELECT jsonb_build_object('active',active,'restart_lsn',restart_lsn,
        'confirmed_flush_lsn',confirmed_flush_lsn) FROM pg_replication_slots
        WHERE slot_name='{slot}' AND database=current_database() AND NOT temporary'''
    initial, = map(json.loads, control.query(feedback))
    assert not initial['active']
    assert control.query(f'''SELECT confirmed_flush_lsn < {sql_literal(boundary)}::pg_lsn
        FROM pg_replication_slots WHERE slot_name='{slot}' ''') == ['t']
    assert control.query(f'''SELECT active AND temporary AND active_pid={int(exporter)}
        FROM pg_replication_slots WHERE slot_name='{temporary}' ''') == ['t']
    scope = f'lake_direct_{sub}'
    invisible = f'''SELECT to_regclass('{mirror}') IS NULL
        AND NOT EXISTS (SELECT FROM {scope}.stream)
        AND NOT EXISTS (SELECT FROM {scope}.mapping)
        AND NOT EXISTS (SELECT FROM {scope}.snapshot_state)
        AND NOT EXISTS (SELECT FROM {scope}.snapshot_tables)
        AND NOT EXISTS (SELECT FROM {SCHEMA}.native_receipt({sub}))
        AND NOT EXISTS (SELECT FROM {ACTIVATIONS} WHERE subscription_id={sub})
        AND NOT EXISTS (SELECT FROM {SCHEMA}.native_target_identity WHERE subscription_id={sub})'''

    def verify_unpublished():
        assert control.query(invisible) == ['t'], 'initial snapshot became visible before recovery'
        assert list(map(json.loads, control.query(feedback))) == [initial], 'retained slot feedback changed'

    verify_unpublished()
    parked = parked_query(sub)
    control.query(f'REVOKE lake_replication_admin FROM {admin}')
    try:
        assert operator.query("SELECT pg_has_role(session_user,'lake_replication_admin','USAGE')") == ['f']
        assert control.query(f'SELECT EXISTS ({blocked})') == ['t']
        # The admitted transaction holds the launch fence until it finishes.
        # Release it only after revocation commits, before the next admission.
        assert control.query(f'SELECT pg_advisory_unlock({lock})') == ['t']
        wait_until(control, parked, timeout=30)
        assert not Path('/proc', supervisor).exists(), 'the revoked snapshot supervisor survived the stop'
        wait_until(control, f'''SELECT NOT EXISTS (SELECT FROM pg_stat_activity
            WHERE datname=current_database() AND pid IN ({copier},{int(guard)},{int(exporter)}))
            AND NOT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name='{temporary}')''', timeout=15)
        admin_sql(admin_psql, f'ALTER SUBSCRIPTION {slot} ENABLE', passwords=passwords, sqlstate='42501')
        operator.query(f"UPDATE {source} SET note='updated after snapshot revocation' WHERE id=1")
        verify_unpublished()
    finally:
        control.query(f'GRANT lake_replication_admin TO {admin} WITH INHERIT TRUE')
    observe_parked(control, parked, verify_unpublished)
    return dict(staged_bytes=int(charge), abandoned_attempt=attempt, abandoned_generation=generation, staged_rows=PAGE_SIZE,
                abandoned_snapshot=snapshot, abandoned_boundary=boundary, retained_slot=initial)


def revoke_inflight_publication(control, operator, admin, worker, slot, sub, source, mirror, rows, before):
    scope = f'lake_direct_{sub}'
    lock = f'1818321765,{sub}'
    naptime, = map(int, control.query('SHOW lake_replication.launcher_naptime_ms'))
    supervisor, = control.query(f'''SELECT supervisor_pid FROM {SCHEMA}.service_status
        WHERE subscription_id={sub} AND state='running' AND supervisor_pid>1''')
    assert Path('/proc', supervisor).exists()
    identity = f'''SELECT n.subscription_id,n.slot_name,a.attempt_id,a.target_relation,'{mirror}'::regclass::oid
        FROM {SCHEMA}.native_registration n JOIN {ACTIVATIONS} a USING (subscription_id)
        WHERE n.subscription_id={sub}'''
    original_identity, = control.query(identity)
    # The deferred stream trigger runs at COMMIT, after data and receipt writes
    # and while the publication still holds its service and launch fences.
    control.query(f'''CREATE TEMP TABLE before_inflight_cdc AS SELECT id,note FROM {source};
        CREATE FUNCTION {scope}.pause_revoked_publication() RETURNS trigger
        LANGUAGE plpgsql SET search_path=pg_catalog AS $$
        BEGIN
            PERFORM pg_advisory_xact_lock({lock});
            RETURN NULL;
        END $$;
        CREATE CONSTRAINT TRIGGER pause_revoked_publication AFTER UPDATE ON {scope}.stream
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.commits > OLD.commits)
        EXECUTE FUNCTION {scope}.pause_revoked_publication();
        SELECT pg_advisory_lock({lock})''')
    parked = parked_query(sub)
    try:
        operator.query(f'''BEGIN;
            UPDATE {source} SET note='updated in the admitted publication' WHERE id=1;
            DELETE FROM {source} WHERE id=4;
            INSERT INTO {source} VALUES ({rows + 3},'inserted in the admitted publication');
            COMMIT''')
        blocked = f'''SELECT a.pid FROM pg_stat_activity a JOIN pg_locks l USING (pid)
            WHERE a.datname=current_database() AND a.usename='{worker}' AND a.backend_xid IS NOT NULL
                AND l.locktype='advisory' AND l.classid=1818321765 AND l.objid={sub}
                AND l.objsubid=2 AND NOT l.granted AND pg_backend_pid()=ANY(pg_blocking_pids(a.pid))'''
        wait_until(control, f'SELECT EXISTS ({blocked})', timeout=30)
        publisher, = map(int, control.query(blocked))
        control.query(f'CREATE TEMP TABLE admitted_inflight_cdc AS SELECT id,note FROM {source}')
        old_rows = exact_rows('SELECT id,note FROM pg_temp.before_inflight_cdc', mirror)
        admitted_rows = exact_rows('SELECT id,note FROM pg_temp.admitted_inflight_cdc', mirror)

        control.query(f'REVOKE lake_replication_admin FROM {admin}')
        try:
            assert operator.query("SELECT pg_has_role(session_user,'lake_replication_admin','USAGE')") == ['f']
            # Queue another source commit while the first writer still holds
            # its fence. It must remain pending until explicit ENABLE.
            retained_floor, = control.query('SELECT pg_current_wal_insert_lsn()')
            operator.query(f"UPDATE {source} SET note='updated after in-flight revocation' WHERE id=3")
            started = time.monotonic()
            while True:
                assert control.query(blocked) == [str(publisher)]
                assert control.query(parked) == ['f'], 'subscription stopped before the admitted publication resolved'
                # The supervisor can disconnect the capture child before the
                # PostgreSQL publisher backend resolves its transaction.
                pending = managed_position(control, slot)
                assert pending == dict(before, slot_active=pending['slot_active'],
                                       service_state=pending['service_state']), (before, pending)
                assert control.query(f'SELECT {old_rows}') == ['t']
                held_ms = round((time.monotonic() - started) * 1000)
                if held_ms >= 3 * naptime:
                    break
                time.sleep(0.1)

            assert control.query(f'SELECT pg_advisory_unlock({lock})') == ['t']
            wait_until(control, parked, timeout=30)
            assert not Path('/proc', supervisor).exists()
            stopped = managed_position(control, slot)
            assert stopped == dict(before, commits=before['commits'] + 1, publications=before['publications'] + 1,
                                   published_lsn=stopped['published_lsn'], replay_floor=stopped['published_lsn'],
                                   confirmed_flush_lsn=stopped['confirmed_flush_lsn'],
                                   service_state='stopped', slot_active=False), stopped
            assert control.query(f'''SELECT {sql_literal(before['published_lsn'])}::pg_lsn < published_lsn
                AND confirmed_flush_lsn BETWEEN {sql_literal(before['confirmed_flush_lsn'])}::pg_lsn AND replay_floor
                AND replay_floor <= {sql_literal(retained_floor)}::pg_lsn
                FROM {SCHEMA}.native_subscription_status WHERE subscription_id={sub}''') == ['t']
            assert control.query(f'SELECT {admitted_rows}') == ['t']
        finally:
            control.query(f'GRANT lake_replication_admin TO {admin} WITH INHERIT TRUE')

        def verify_stopped():
            assert managed_position(control, slot) == stopped
            assert control.query(f'SELECT {admitted_rows}') == ['t']

        observe_parked(control, parked, verify_stopped)
    finally:
        control.query(f'''SELECT pg_advisory_unlock({lock}); DROP TRIGGER pause_revoked_publication ON {scope}.stream;
            DROP FUNCTION {scope}.pause_revoked_publication()''')

    operator.query(f'ALTER SUBSCRIPTION {slot} ENABLE')
    recovered = wait_for_cdc(control, slot, stopped['commits'] + 1, retained_floor)
    assert recovered['generation'] > stopped['generation']
    assert recovered['publications'] == stopped['publications'] + 1
    assert control.query(identity) == [original_identity]
    compare_current_rows(control, (source,), (mirror,), (rows,))
    return dict(launcher_naptime_ms=naptime, blocked_after_revocation_ms=held_ms, publisher_pid=publisher,
                supervisor_pid=int(supervisor), before=before, stopped=stopped, recovered=recovered,
                retained_floor=retained_floor, stopped_rows_exact=True, recovered_rows_exact=True,
                original_identity_preserved=True)


def exercise(conninfo, trusted_install=False, admin_check=None, aiven_admin=False):
    if not __debug__:
        raise RuntimeError('snapshot verification requires Python assertions')
    if not Path('/proc/self/environ').is_file():
        raise RuntimeError('run on the installed Linux PostgreSQL host with local process access')
    psql_args = ['psql', '-XAtqw', '-v', 'ON_ERROR_STOP=1', '-v', 'VERBOSITY=verbose', '--dbname']
    psql = psql_args + [conninfo + ' replication=false connect_timeout=10']
    schema = 'native_self_' + uuid.uuid4().hex[:12]
    admin, worker, unmanaged, namespace, publication, slot = (
        schema + '_' + suffix for suffix in ('admin', 'worker', 'unmanaged', 'mirror', 'pub', 'retained'))
    source, mirror = f'{schema}.orders', f'{namespace}.orders'
    rows = PAGE_SIZE + 5
    worker_secret = 'lake_fixture_scram_' + secrets.token_urlsafe(32)
    rotated_secret = 'lake_fixture_scram_' + secrets.token_urlsafe(32)
    with ExitStack() as fixture:
        control = Session(psql)
        fixture.callback(control.close)
        if control.query(f'SELECT EXISTS (SELECT FROM {SCHEMA}.subscriptions)') != ['f']:
            raise RuntimeError('the self-service snapshot fixture requires an empty disposable database')
        database, port = control.query('SELECT current_database(); SHOW port')
        db_identifier = '"' + database.replace('"', '""') + '"'
        _, source_login, source_secret = fixture.enter_context(delegated_login(control, schema + '_auth'))
        rotated_source = 'lake_fixture_scram_' + secrets.token_urlsafe(32)
        passwords = (source_secret, worker_secret, rotated_secret, rotated_source)
        control.query(f'''BEGIN;
            CREATE ROLE {admin} LOGIN NOSUPERUSER CREATEROLE
                {'CREATEDB REPLICATION' if aiven_admin else 'NOCREATEDB NOREPLICATION'}
                IN ROLE lake_replication_admin;
            CREATE ROLE {unmanaged} LOGIN NOSUPERUSER;
            GRANT CREATE ON DATABASE {db_identifier} TO {admin};
            ALTER ROLE {admin} SET password_encryption='scram-sha-256';
            ALTER ROLE {admin} SET log_statement='none';
            ALTER ROLE {admin} SET log_min_error_statement='panic';
            ALTER ROLE {admin} SET log_min_duration_statement=-1;
            ALTER ROLE {admin} SET log_min_duration_sample=-1;
            ALTER ROLE {admin} SET log_transaction_sample_rate=0;
            ALTER ROLE {admin} SET log_duration=off;
            COMMIT''')

        def cleanup_roles():
            if control.query("SELECT to_regclass('lake_replication.native_worker_credentials') IS NOT NULL") == ['t']:
                control.query(f'''DELETE FROM {SCHEMA}.native_worker_credentials
                WHERE administrator='{admin}'::regrole AND worker_name IN ('{worker}','{unmanaged}')''')
            control.query(f'''DROP OWNED BY {admin}, {unmanaged}; DROP ROLE {admin}, {unmanaged}''')

        fixture.callback(cleanup_roles)
        loopback = f'host=127.0.0.1 port={int(port)} dbname={escaped_conninfo(database)} sslmode=disable'
        admin_psql = psql_args + [f'{loopback} user={admin} replication=false connect_timeout=10']
        if trusted_install:
            # The installed control file is unchanged. Only this disposable login
            # sees the root-owned PG18 test overlay, and only for installation.
            control.query("DROP EXTENSION lake_replication")
            # Explicit VERSION leaves prerequisite upgrades with their provider owner.
            install = "CREATE EXTENSION lake_replication WITH SCHEMA public VERSION '0.1.0-beta.5'"
            admin_sql(admin_psql, install, passwords=passwords, sqlstate='42501',
                      message='permission denied to create extension')
            control.query(f'''GRANT CREATE ON DATABASE {db_identifier} TO {unmanaged};
                ALTER ROLE {unmanaged} IN DATABASE {db_identifier}
                SET extension_control_path='/opt/lake-trusted-test:$system' ''')
            try:
                admin_sql(psql_args + [f'{loopback} user={unmanaged}'], install, passwords=passwords,
                          sqlstate='42501', message='installation requires provider-granted lake_replication_admin')
                assert control.query("SELECT to_regnamespace('lake_replication') IS NULL") == ['t']
            finally:
                control.query(f'''ALTER ROLE {unmanaged} IN DATABASE {db_identifier} RESET extension_control_path;
                    REVOKE CREATE ON DATABASE {db_identifier} FROM {unmanaged}''')
            control.query(f"""ALTER ROLE {admin} IN DATABASE {db_identifier}
                SET extension_control_path='/opt/lake-trusted-test:$system'""")
            try:
                admin_sql(admin_psql, install, passwords=passwords)
            finally:
                control.query(f'ALTER ROLE {admin} IN DATABASE {db_identifier} RESET extension_control_path')
            assert control.query(f"""SELECT e.extowner='{admin}'::regrole AND NOT a.rolsuper
                AND provider.rolsuper AND provider.oid<>a.oid AND c.relowner=provider.oid
                AND p.proowner=provider.oid
                FROM pg_extension e JOIN pg_roles a ON a.oid=e.extowner
                JOIN pg_namespace n ON n.nspname='lake_replication'
                JOIN pg_roles provider ON provider.oid=n.nspowner
                JOIN pg_class c ON c.oid='lake_replication.native_worker_credentials'::regclass
                JOIN pg_proc p ON p.oid='lake_replication.base_launcher(internal)'::regprocedure
                WHERE e.extname='lake_replication'""") == ['t']
        assert control.query("""
            SELECT count(*) > 0, bool_and(COALESCE(path.setting IN (
                'search_path=pg_catalog, pg_temp',
                'search_path=pg_catalog, lake_replication, pg_temp'
            ), false)), bool_and(NOT EXISTS (
                SELECT FROM aclexplode(COALESCE(p.proacl, acldefault('f', p.proowner))) AS acl
                WHERE acl.grantee=0 AND acl.privilege_type='EXECUTE'
            ))
            FROM pg_proc AS p
            LEFT JOIN LATERAL unnest(p.proconfig) AS path(setting) ON path.setting LIKE 'search_path=%'
            WHERE p.pronamespace='lake_replication'::regnamespace AND p.prosecdef
        """) == ['t|t|t']
        operator = Session(admin_psql)
        fixture.callback(operator.close)
        assert operator.query(f'''SELECT session_user=current_user AND session_user='{admin}'
            AND rolcanlogin AND rolcreaterole AND NOT rolsuper AND rolreplication = {aiven_admin} AND rolcreatedb = {aiven_admin}
            AND NOT rolbypassrls AND ARRAY(
                SELECT g.rolname::text FROM pg_auth_members m JOIN pg_roles g ON g.oid=m.roleid
                WHERE m.member=r.oid ORDER BY g.rolname)=ARRAY['lake_replication_admin']
            AND NOT has_table_privilege('{SCHEMA}.native_worker_credentials','SELECT')
            FROM pg_roles r WHERE rolname=session_user''') == ['t']

        blocked_removals = []
        revoked_denials = []

        def reject_removal(label, command, *, setup=None, detail=None):
            # Synthetic cleanup rows stay private to a transaction and never
            # authorize a real launcher cleanup. DROP executes as the owner.
            connection = psql if setup else admin_psql
            prepare = f'{setup}; SET LOCAL ROLE {admin};' if setup else ''
            admin_sql(connection, f"BEGIN; SET LOCAL lock_timeout='5s'; {prepare} {command}; ROLLBACK",
                      passwords=passwords, sqlstate='55000',
                      message=detail or 'cannot drop extension lake_replication while replication state remains')
            blocked_removals.append(label)

        def set_credentials(role, password):
            return f"SELECT {SCHEMA}.set_native_worker_credentials('{role}'::name,{sql_literal(password)})"

        def bind_source(password, sqlstate=None):
            # psql sends the generated URL-safe password as a protocol parameter.
            admin_sql(admin_psql, rf"""SELECT {SCHEMA}.set_native_source_credentials(
                '{worker}'::name,'{source_login}'::name,$1::text)
                \bind {password}
                \g
                """, passwords=passwords, sqlstate=sqlstate)

        # Exercise the documented local credential workflow with either
        # owner model. Keep the minimal stock case for inline compatibility.
        local_source = trusted_install or aiven_admin
        extension_owner, = control.query("SELECT extowner FROM pg_extension WHERE extname='lake_replication'")
        if not trusted_install:
            assert control.query(f'''SELECT provider.rolsuper AND provider.oid<>'{admin}'::regrole
                AND n.nspowner=provider.oid AND c.relowner=provider.oid AND p.proowner=provider.oid
                FROM pg_roles provider JOIN pg_namespace n ON n.nspname='lake_replication'
                JOIN pg_class c ON c.oid='lake_replication.native_worker_credentials'::regclass
                JOIN pg_proc p ON p.oid='lake_replication.base_launcher(internal)'::regprocedure
                WHERE provider.oid={int(extension_owner)}''') == ['t']
        source_connection = 'lake_local' if local_source else f'{loopback} user={source_login} password={source_secret}'
        clear_credentials = f"SELECT {SCHEMA}.clear_native_worker_credentials('{worker}'::name)"

        try:
            control.query(f'GRANT {unmanaged} TO {admin} WITH ADMIN FALSE')
            assert control.query(f'''SELECT NOT admin_option FROM pg_auth_members
                WHERE member='{admin}'::regrole AND roleid='{unmanaged}'::regrole''') == ['t']
            admin_sql(admin_psql, set_credentials(unmanaged, worker_secret), passwords=passwords, sqlstate='42501')
            control.query(f'REVOKE {unmanaged} FROM {admin}')
            assert control.query(f'''SELECT NOT EXISTS (SELECT FROM {SCHEMA}.native_worker_credentials
                WHERE worker_oid='{unmanaged}'::regrole)''') == ['t']
            admin_sql(admin_psql, f"CREATE ROLE {worker} LOGIN NOSUPERUSER PASSWORD {sql_literal(worker_secret)}",
                      passwords=passwords)
            assert control.query(f'''SELECT admin_option FROM pg_auth_members
                WHERE member='{admin}'::regrole AND roleid='{worker}'::regrole''') == ['t']
            operator.query(f'''CREATE SCHEMA {schema}; CREATE SCHEMA {namespace};
                CREATE TABLE {source} (id bigint PRIMARY KEY,note text);
                INSERT INTO {source}
                SELECT id,CASE WHEN id % 19=0 THEN NULL ELSE 'café '||id::text END
                FROM generate_series(1,{rows}) AS seed(id);
                CREATE PUBLICATION {publication} FOR TABLE {source};
                GRANT USAGE ON SCHEMA {schema} TO {source_login}, {worker};
                GRANT SELECT ON {source} TO {source_login}, {worker}''')
            assert control.query(f'''SELECT nspowner='{admin}'::regrole FROM pg_namespace
                WHERE nspname='{namespace}' ''') == ['t']
            slot_limit, = control.query('SHOW max_slot_wal_keep_size')
            if admin_check:
                for login, expected in ((unmanaged, 'fail'), (worker, 'pass')):
                    check = subprocess.run(admin_psql + [
                        '-v', f'worker_login={login}', '-v', f'source_login={source_login}',
                        '-v', f'publication={publication}', '-v', f'destination_schema={namespace}',
                        '-v', 'required_slots=2', '-v', 'required_senders=2', '-f', admin_check], text=True, capture_output=True, timeout=30)
                    report = {fields[0]: fields[1] for line in check.stdout.splitlines()
                              if len(fields := line.split('|', 2)) == 3}
                    assert check.returncode == (3 if login == unmanaged else 0), (report, check.stderr)
                    if slot_limit == '-1':
                        assert report.get('slot_wal_retention') == 'warning', report
                        assert 'max_slot_wal_keep_size=-1' in check.stdout
                    else:
                        assert 'slot_wal_retention' not in report, report
                    assert report['worker_role'] == expected and report['provider_runtime'] == 'unverified'
                    assert all(report[key] == 'pass' for key in (
                        'effective_admin_role', 'managed_admin_api', 'publication', 'source_table_access',
                        'slot_capacity', 'sender_capacity'))
            admin_sql(admin_psql, set_credentials(worker, worker_secret), passwords=passwords)
            assert control.query(f'''SELECT administrator='{admin}'::regrole
                FROM {SCHEMA}.native_worker_credentials WHERE worker_oid='{worker}'::regrole''') == ['t']
            with worker_scram(control, database, port, worker, worker_secret):
                create = f'''CREATE SUBSCRIPTION {slot} CONNECTION {sql_literal(source_connection)}
                    PUBLICATION {publication} WITH (lake_target='iceberg',
                        lake_native_worker='{worker}',lake_target_schema='{namespace}',
                        lake_snapshot_mode='resumable')'''
                if local_source:
                    admin_sql(admin_psql, create, passwords=passwords, sqlstate='42501',
                              message='local source credentials unavailable')
                    bind_source(source_secret)
                    admin_sql(admin_psql, f"SELECT * FROM {SCHEMA}.local_source_login('{worker}')",
                              passwords=passwords, sqlstate='42501')
                snapshot_revocation = None
                inflight_revocation = None
                with ExitStack() as initial_copy:
                    if local_source:
                        lock = initial_copy.enter_context(pause_initial_snapshot(control, schema, source))
                    admin_sql(admin_psql, create, passwords=passwords)
                    sub, generation = map(int, control.query(f'''SELECT n.subscription_id,n.generation
                        FROM {SCHEMA}.native_registration n JOIN {SCHEMA}.worker_launch_config l USING (subscription_id)
                        WHERE n.slot_name='{slot}' AND n.snapshot_mode='resumable' AND n.operator_oid='{admin}'::regrole
                            AND l.native_sql_login AND l.credential_file IS NULL
                            AND NOT EXISTS (SELECT FROM {SCHEMA}.native_delegations
                                WHERE worker_oid='{worker}'::regrole OR operator_oid='{admin}'::regrole)''')[0].split('|'))
                    if local_source:
                        snapshot_revocation = revoke_initial_snapshot(control, operator, admin_psql, passwords,
                            admin, worker, slot, sub, generation, source, mirror, lock)
                if snapshot_revocation:
                    operator.query(f'ALTER SUBSCRIPTION {slot} ENABLE')
                    generation, = map(int, control.query(f'''SELECT generation FROM {SCHEMA}.native_registration
                        WHERE subscription_id={sub} AND running'''))
                    assert generation > snapshot_revocation['abandoned_generation']
                prepare = f'{SCHEMA}.prepare_native_worker(bigint,bigint)'
                assert control.query(f"""SELECT has_function_privilege('{worker}', '{prepare}', 'EXECUTE'),
                    has_function_privilege('{admin}', '{prepare}', 'EXECUTE'),
                    has_function_privilege('{unmanaged}', '{prepare}', 'EXECUTE')""") == ['t|f|f']
                processes = verify_processes(control, sub, generation, passwords, {
                    'lake-replication-supervisor', 'lake-replication-direct-init', 'lake-replication-direct',
                })
                wait_until(control, f'''SELECT activated AND released_at IS NOT NULL AND dispatch_verified_at>=released_at
                    FROM {KEEPERS} WHERE subscription_id={sub} AND generation={generation}''', timeout=120)
                attempt, boundary = control.query(f'''SELECT attempt_id,published_lsn FROM {ACTIVATIONS}
                    WHERE subscription_id={sub} AND generation={generation} AND copied_rows={rows}
                        AND published_lsn=replay_lsn AND target_relation='{mirror}'::regclass''')[0].split('|')
                compare_current_rows(control, (source,), (mirror,), (rows,))
                if snapshot_revocation:
                    abandoned = snapshot_revocation['abandoned_attempt']
                    assert int(attempt) > abandoned
                    assert control.query(f'''SELECT NOT old.activated AND old.released_at IS NOT NULL
                        AND old.dispatch_verified_at IS NULL AND old.invalidation_reason IS NOT NULL
                        AND current.snapshot_name<>old.snapshot_name AND current.consistent_lsn>old.consistent_lsn
                        AND to_regclass('{SCHEMA}.native_snapshot_stage_{abandoned}') IS NULL
                        AND NOT EXISTS (SELECT FROM {RESERVATIONS} WHERE attempt_id={abandoned})
                        AND NOT EXISTS (SELECT FROM {PROGRESS} WHERE attempt_id={abandoned})
                        AND NOT EXISTS (SELECT FROM {RECEIPTS} WHERE attempt_id={abandoned})
                        AND NOT EXISTS (SELECT FROM {ACTIVATIONS} WHERE attempt_id={abandoned})
                        FROM {KEEPERS} old CROSS JOIN {KEEPERS} current
                        WHERE old.attempt_id={abandoned} AND current.attempt_id={int(attempt)}''') == ['t']
                    assert operator.query(f'SELECT staged_bytes FROM {SCHEMA}.native_staging_budget') == ['0']
                    snapshot_revocation.update(recovered_attempt=int(attempt), recovered_generation=generation,
                                               recovered_boundary=boundary, copied_rows=rows)

                operator.query(f'''BEGIN;
                    UPDATE {source} SET note='updated after activation' WHERE id=1;
                    DELETE FROM {source} WHERE id=2;
                    INSERT INTO {source} VALUES ({rows + 1},'inserted after activation');
                    COMMIT''')
                cdc = wait_for_cdc(control, slot, 1, boundary)
                assert cdc['generation'] == generation and cdc['publications'] == 1, cdc
                compare_current_rows(control, (source,), (mirror,), (rows,))

                if local_source:
                    assert control.query(f'''SELECT n.native_sql_source AND c.source_password IS NULL
                        AND position('password' in c.conninfo)=0 AND c.source_user='{source_login}'
                        FROM {SCHEMA}.native_registration n
                        JOIN {SCHEMA}.source_connections c USING (subscription_id)
                        WHERE n.subscription_id={sub}''') == ['t']
                    dump = subprocess.run(['pg_dump', '--data-only', '--extension=lake_replication',
                                           '--dbname', conninfo], capture_output=True, timeout=60)
                    assert dump.returncode == 0 and slot.encode() in dump.stdout, 'missing subscription in dump'
                    assert b'lake_fixture_scram_' not in dump.stdout, 'fixture secret in extension data dump'
                    bind_source(rotated_source, sqlstate='55000')
                    if trusted_install:
                        reject_removal('running', 'DROP EXTENSION lake_replication')
                rotate_credentials = set_credentials(worker, rotated_secret)
                admin_sql(admin_psql, rotate_credentials, passwords=passwords, sqlstate='55000')
                stopped = f'''SELECT NOT slot_active AND service_state='stopped'
                    FROM {SCHEMA}.native_subscription_status WHERE subscription_id={sub}'''
                retained_write = f"INSERT INTO {source} VALUES ({rows + 2},'inserted while stopped')"
                if local_source:
                    active_supervisor, = control.query(f'''SELECT supervisor_pid
                        FROM {SCHEMA}.native_subscription_status
                        WHERE subscription_id={sub} AND running AND service_state='running' AND slot_active
                            AND supervisor_pid>1''')
                    supervisor = Path('/proc') / active_supervisor
                    assert supervisor.is_dir(), 'the publisher supervisor was not active at revocation'
                    parked = parked_query(sub)
                    parked_position = dict(cdc, service_state='stopped', slot_active=False)
                    # Track the private credential row version without reading its secrets.
                    paused_state = f'''SELECT e.oid,e.extowner,to_jsonb(s),to_jsonb(n),to_jsonb(l),to_jsonb(c),
                        credentials.xmin,r.active,r.restart_lsn,r.confirmed_flush_lsn,a.published_lsn
                        FROM {SCHEMA}.subscriptions s
                        JOIN {SCHEMA}.native_registration n USING (subscription_id)
                        JOIN {SCHEMA}.worker_launch_config l USING (subscription_id)
                        LEFT JOIN {SCHEMA}.checkpoints c USING (subscription_id)
                        JOIN {SCHEMA}.native_worker_credentials credentials USING (worker_oid)
                        JOIN {ACTIVATIONS} a USING (subscription_id)
                        JOIN pg_replication_slots r ON r.slot_name=n.slot_name
                        CROSS JOIN pg_extension e
                        WHERE s.subscription_id={sub} AND e.extname='lake_replication'
                            AND e.extowner={int(extension_owner)}'''
                    current_membership = f'''SELECT session_user=current_user AND session_user='{admin}',
                        pg_has_role(session_user,'lake_replication_admin','MEMBER'),
                        pg_has_role(session_user,'lake_replication_admin','USAGE')'''
                    assert operator.query(current_membership) == ['t|t|t']
                    control.query(f'REVOKE lake_replication_admin FROM {admin}')
                    try:
                        assert operator.query(current_membership) == ['t|f|f']
                        if admin_check:
                            denied = subprocess.run(admin_psql + ['-f', admin_check],
                                                    text=True, capture_output=True, timeout=30)
                            assert denied.returncode == 3 and 'effective_admin_role|fail|' in denied.stdout
                            assert 'managed_admin_api|fail|' in denied.stdout
                        wait_until(control, parked, timeout=30)
                        assert not supervisor.exists(), 'the revoked publisher supervisor survived the stop'
                        assert managed_position(control, slot) == parked_position
                        stopped_before_denials, = control.query(paused_state)
                        status = f'SELECT subscription_id FROM {SCHEMA}.native_subscription_status WHERE subscription_id={sub}'
                        for label, statement in (
                            ('enable', f'ALTER SUBSCRIPTION {slot} ENABLE'),
                            ('drop', f'DROP SUBSCRIPTION {slot}'),
                            ('set_worker_credentials', rotate_credentials),
                            ('clear_worker_credentials', clear_credentials),
                            ('read_status', status),
                        ):
                            admin_sql(admin_psql, statement, passwords=passwords, sqlstate='42501')
                            revoked_denials.append(label)
                        bind_source(rotated_source, sqlstate='42501')
                        revoked_denials.append('set_source_credentials')
                        compare_current_rows(control, (source,), (mirror,), (rows,))
                        operator.query(retained_write)
                        control.query(f'GRANT lake_replication_admin TO {admin} WITH INHERIT FALSE')
                        assert operator.query(current_membership) == ['t|t|f']
                        admin_sql(admin_psql, create, passwords=passwords, sqlstate='42501',
                                  message='must be superuser or have privileges of role "lake_replication_admin"')
                        revoked_denials.append('create_without_inheritance')
                        assert control.query(paused_state) == [stopped_before_denials]
                    finally:
                        control.query(f'GRANT lake_replication_admin TO {admin} WITH INHERIT TRUE')
                    assert operator.query(current_membership) == ['t|t|t']
                    assert operator.query(status) == [str(sub)]
                    # Watch several launcher intervals with a pending source commit after regrant.
                    def verify_parked_position():
                        assert managed_position(control, slot) == parked_position
                    observe_parked(control, parked, verify_parked_position)
                    control.query(f'ALTER ROLE {worker} NOLOGIN')
                    try:
                        admin_sql(admin_psql, f'ALTER SUBSCRIPTION {slot} ENABLE',
                                  passwords=passwords, sqlstate='42501',
                                  message='restore the original administrator and worker grants')
                        assert control.query(parked) == ['t']
                        assert managed_position(control, slot) == parked_position
                    finally:
                        control.query(f'ALTER ROLE {worker} LOGIN')
                    expect = f'SELECT id,note FROM {source} WHERE id <> {rows + 2}'
                    assert control.query(f'SELECT {exact_rows(expect, mirror)}') == ['t']
                    if trusted_install:
                        reject_removal('stopped', 'DROP EXTENSION lake_replication CASCADE')
                else:
                    operator.query(f'ALTER SUBSCRIPTION {slot} DISABLE')
                    wait_until(control, stopped, timeout=30)
                admin_sql(admin_psql, clear_credentials, passwords=passwords, sqlstate='55000')
                admin_sql(admin_psql, f'''BEGIN;
                    ALTER ROLE {worker} PASSWORD {sql_literal(rotated_secret)};
                    {rotate_credentials};
                    COMMIT''', passwords=passwords)
                verify_source_authentication(database, port, worker, rotated_secret)
                verify_retired_password(loopback, worker, worker_secret)
                if local_source:
                    set_source_password(psql, source_login, rotated_source)
                    bind_source(rotated_source)
                    verify_retired_password(loopback, source_login, source_secret)
                    verify_source_authentication(database, port, source_login, rotated_source)
                if not local_source:
                    operator.query(retained_write)
                operator.query(f'ALTER SUBSCRIPTION {slot} ENABLE')
                resumed = wait_for_cdc(control, slot, 2, cdc['published_lsn'])
                assert resumed['generation'] > generation and resumed['publications'] == 2, resumed
                compare_current_rows(control, (source,), (mirror,), (rows + 1,))
                assert control.query(f'''SELECT count(*) FILTER (WHERE activated)=1
                    AND max(attempt_id)={int(attempt)} AND count(*)={2 if snapshot_revocation else 1}
                    FROM {KEEPERS} WHERE subscription_id={sub}''') == ['t']
                verify_processes(control, sub, resumed['generation'], passwords,
                                 {'lake-replication-supervisor', 'lake-replication-direct'})
                if local_source:
                    inflight_revocation = revoke_inflight_publication(control, operator, admin, worker, slot, sub,
                                                                    source, mirror, rows + 1, resumed)

                operator.query(f'ALTER SUBSCRIPTION {slot} DISABLE')
                wait_until(control, stopped, timeout=30)
                operator.query(f'DROP SUBSCRIPTION {slot}')
                assert control.query(f'''SELECT to_regnamespace('lake_direct_{sub}') IS NULL
                    AND NOT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name='{slot}')
                    AND NOT EXISTS (SELECT FROM {SCHEMA}.subscriptions WHERE subscription_id={sub})''') == ['t']
                operator.query(clear_credentials)
                assert control.query(f'''SELECT NOT EXISTS (SELECT FROM {SCHEMA}.native_worker_credentials
                    WHERE worker_oid='{worker}'::regrole)''') == ['t']
            if not trusted_install:
                admin_sql(admin_psql, 'DROP EXTENSION lake_replication', passwords=passwords, sqlstate='42501')
                assert control.query("SELECT extowner FROM pg_extension WHERE extname='lake_replication'") == [extension_owner]
                compare_current_rows(control, (source,), (mirror,), (rows + 1,))
            if trusted_install:
                reject_removal('pending_slot', 'DROP EXTENSION lake_replication',
                               setup=f'''INSERT INTO {SCHEMA}.pending_cleanup(subscription_id,source_slot_name)
                                   VALUES ({sub},'{slot}')''', detail='Source slot cleanup is still pending')
                pending_spill = f'''UPDATE {SCHEMA}.native_spill_generations
                    SET cleanup_pending=true, spill_settings='{{}}'::jsonb
                    WHERE subscription_id={sub} AND obsolete'''
                reject_removal('pending_spill', 'DROP EXTENSION lake_replication CASCADE',
                               setup=pending_spill, detail='Native spill cleanup is still pending')
                reject_removal('drop_owned', f'DROP OWNED BY {admin} CASCADE',
                               setup=pending_spill, detail='Native spill cleanup is still pending')
                owner_ids = f'''SELECT '{mirror}'::regclass::oid, '{source}'::regclass::oid,
                    'lake_replication_admin'::regrole::oid, 'lake_replication_worker'::regrole::oid,
                    'lake_replication_native_operator'::regrole::oid'''
                before = control.query(owner_ids)
                operator.query('DROP EXTENSION lake_replication')
                assert control.query('''SELECT to_regnamespace('lake_replication') IS NULL
                    AND NOT EXISTS (SELECT FROM pg_extension WHERE extname='lake_replication')''') == ['t']
                assert control.query(owner_ids) == before
                compare_current_rows(control, (source,), (mirror,), (rows + 1,))
        finally:
            with ExitStack() as recovery:
                cleanup_control = Session(psql)
                recovery.callback(cleanup_control.close)
                cleanup_control.query("SET statement_timeout='25s'; SET lock_timeout='5s'")
                installed = cleanup_control.query("SELECT to_regnamespace('lake_replication') IS NOT NULL")
                clean = cleanup if installed == ['t'] else cleanup_objects
                clean(cleanup_control, schema, namespace, worker, slot, publication)
        return dict(slot_wal_limit=slot_limit, aiven_admin=aiven_admin, admin_preflight=bool(admin_check), trusted_install=trusted_install, create_only_denied=trusted_install,
                    provider_ownership_preserved=not trusted_install, local_source_rotated=local_source,
                    extension_dump_secret_free=local_source,
                    blocked_removals=blocked_removals, mirror_and_roles_preserved=trusted_install,
                    revoked_denials=revoked_denials, revoked_state_preserved=local_source,
                    worker_nologin_denied=local_source, active_revocation_stopped=local_source, regrant_stayed_stopped=local_source,
                    snapshot_revocation=snapshot_revocation, inflight_revocation=inflight_revocation,
                    subscription_id=sub, snapshot_rows=rows, final_rows=rows + 1, activation_lsn=boundary,
                    cdc=cdc, resumed=resumed, processes_checked=processes, worker_scram=True, source_scram=True,
                    missing_admin_option_denied=True, running_rotation_denied=True, pre_drop_clear_denied=True,
                    stopped_rotation_verified=True, provider_binding=False, credential_file=False,
                    dropped=True, credentials_cleared=True, cleanup_verified=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('conninfo', help='superuser keyword/value libpq connection to a disposable installed primary')
    parser.add_argument('--aiven-admin', action='store_true', help='give the test login CREATEDB and REPLICATION')
    parser.add_argument('--trusted-install', action='store_true', help='use the isolated PG18 provider test overlay')
    parser.add_argument('--admin-check', help='packaged read-only psql preflight')
    args = parser.parse_args()
    if args.conninfo.startswith(('postgresql://', 'postgres://')) or '=' not in args.conninfo:
        parser.error('use keyword/value conninfo and keep passwords out of the command line')
    print(json.dumps(exercise(args.conninfo, args.trusted_install, args.admin_check, args.aiven_admin)))
