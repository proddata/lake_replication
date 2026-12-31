"""Exercise reusable roles in the packaged extension's install preflight."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'push_capture'))
from session import Session

ROOT = Path(__file__).resolve().parents[2]
EXTENSION = ROOT / 'extensions/lake_replication'
SHARED_ROLES = ('lake_replication_admin', 'lake_replication_worker',
                'lake_replication_native_operator')
INSTALL_BARRIER = 0x4C525049


def exercise(connection):
    if not __debug__:
        raise RuntimeError('shared role preflight fixture requires Python assertions')

    command = ['psql', '-XAtqw', '-v', 'ON_ERROR_STOP=1', '-v', 'VERBOSITY=verbose', '--dbname', connection]

    def sql(statement, *, database=None, rejected=None, sqlstate='42501'):
        if database is not None:
            statement = rf'\connect -reuse-previous=on {database}' + '\n' + statement
        result = subprocess.run(command, input=statement, text=True, capture_output=True, timeout=15)
        if rejected:
            assert result.returncode != 0 and f'{sqlstate}:' in result.stderr and rejected in result.stderr, result
        else:
            assert result.returncode == 0, result
        return result.stdout.strip()

    preflight = (EXTENSION / 'shared-role-preflight.sql').read_text()
    rendered = subprocess.check_output(
        [sys.executable, EXTENSION / 'build-native-control.py',
         ROOT / 'experiments/wal_direct/install.sql', EXTENSION / 'native-control.sql'],
        text=True,
    )
    assert rendered.startswith('BEGIN;\n' + preflight)

    roles = ', '.join(f"'{role}'" for role in SHARED_ROLES)
    assert sql(f'SELECT count(*) FROM pg_roles WHERE rolname IN ({roles});') == '0'
    assert sql(f"""
        BEGIN;
        {preflight}
        SELECT count(*) FROM pg_roles WHERE rolname IN ({roles}) AND NOT rolcanlogin;
        ROLLBACK;
        """) == '3'

    # The fixture creates all of its roles atomically to avoid touching names in use.
    sql('BEGIN; CREATE ROLE preflight_member LOGIN; CREATE ROLE preflight_role_manager CREATEROLE; '
        'CREATE ROLE preflight_group NOLOGIN; GRANT preflight_group TO preflight_member; '
        + ''.join(f'CREATE ROLE {role} NOLOGIN; GRANT {role} TO preflight_member; ' for role in SHARED_ROLES)
        + 'COMMIT;')
    try:
        # Grants used by an earlier database survive another install.
        assert sql(preflight + "SELECT pg_has_role('preflight_member', 'lake_replication_worker', 'USAGE');") == 't'

        for role in SHARED_ROLES:
            # As in CREATE EXTENSION, an error rolls back the script and its grants.
            sql(f"""
                BEGIN;
                CREATE TABLE should_roll_back (id int);
                ALTER ROLE {role} LOGIN;
                {preflight}
                COMMIT;
                """, rejected='unsafe attributes on shared role ' + role)
            assert sql("SELECT to_regclass('should_roll_back') IS NULL;") == 't'
            sql(f'BEGIN; GRANT pg_read_all_data TO {role}; {preflight} COMMIT;',
                rejected=f'shared role {role} must not belong to another role')
            sql(f'BEGIN; GRANT {role} TO preflight_member WITH ADMIN OPTION; {preflight} COMMIT;',
                rejected='unsafe membership grant on shared role ' + role)
            assert sql(f"""
                BEGIN;
                GRANT {role} TO preflight_group;
                {preflight}
                SELECT pg_has_role('preflight_group', '{role}', 'USAGE');
                ROLLBACK;
                """) == 't'
            sql(f"""
                BEGIN;
                GRANT {role} TO preflight_group;
                GRANT preflight_group TO preflight_member WITH ADMIN OPTION;
                {preflight}
                COMMIT;
                """, rejected='unsafe membership grant on shared role ' + role)

        role = 'lake_replication_native_operator'
        sql(f"""
            BEGIN;
            DROP ROLE {role};
            SET ROLE preflight_role_manager;
            CREATE ROLE {role} NOLOGIN;
            RESET ROLE;
            {preflight}
            COMMIT;
            """, rejected='unsafe membership grant on shared role ' + role)
        sql(preflight)
    finally:
        sql('DROP ROLE ' + ', '.join((*SHARED_ROLES, 'preflight_member', 'preflight_role_manager', 'preflight_group')) + ';')

    exercise_package(sql, command, preflight)


def exercise_package(sql, command, shared_preflight):
    # Real CREATE EXTENSION executes the package guards under the bootstrap
    # identity. Minimal prerequisite scripts isolate the catalog checks from
    # pg_lake runtime setup. The test entry point stops before migrations.
    with tempfile.TemporaryDirectory(prefix='lake-install-') as root:
        extensions = Path(root) / 'extension'
        extensions.mkdir()
        for name, control, script in (
            ('pg_lake', 'schema = pg_catalog', 'SELECT 1;'),
            ('dblink', '', 'SELECT 1;'),
            ('btree_gist', 'trusted = true', 'SELECT 1;'),
            ('pg_extension_base', 'schema = pg_catalog', """
               CREATE SCHEMA extension_base;
               CREATE FUNCTION extension_base.register_worker(text, regproc)
               RETURNS bigint LANGUAGE c AS '$libdir/plpgsql', 'plpgsql_call_handler';
               REVOKE ALL ON FUNCTION extension_base.register_worker(text, regproc) FROM PUBLIC;
               """),
            ('lake_replication', """
               trusted = true
               requires = 'pg_lake,dblink,pg_extension_base,btree_gist'
               """, (EXTENSION / 'package-install-preflight.sql').read_text() + shared_preflight
                 + """
                 CREATE SCHEMA lake_replication;
                 CREATE TABLE lake_replication.test_heap AS
                     SELECT current_setting('default_tablespace') AS install_tablespace;
                 GRANT USAGE ON SCHEMA lake_replication TO lake_replication_admin,
                     lake_replication_worker, lake_replication_native_operator;
                 GRANT SELECT ON lake_replication.test_heap TO lake_replication_admin,
                     lake_replication_worker, lake_replication_native_operator;
                 """),
        ):
            (extensions / f'{name}.control').write_text("default_version = '1.0'\n" + control)
            (extensions / f'{name}--1.0.sql').write_text(script)

        extension_path = f"SET extension_control_path = '{root}';\n"
        prerequisites = """
            CREATE EXTENSION pg_lake;
            CREATE EXTENSION dblink;
            CREATE EXTENSION pg_extension_base;
            CREATE EXTENSION btree_gist;
        """
        allow_install = r"""
            SELECT format('GRANT CREATE ON DATABASE %I TO preflight_installer, preflight_create_only',
                          current_database()) \gexec
        """
        setup = extension_path + """
            BEGIN;
            CREATE ROLE lake_replication_admin NOLOGIN;
            CREATE ROLE preflight_installer LOGIN IN ROLE lake_replication_admin;
            CREATE ROLE preflight_create_only LOGIN;
        """ + allow_install + prerequisites
        install = """
            SET ROLE preflight_installer;
            CREATE EXTENSION lake_replication WITH SCHEMA pg_catalog;
            RESET ROLE;
        """
        assert sql(setup + install + """
            SELECT e.extowner = 'preflight_installer'::regrole AND s.nspowner = current_user::regrole
            FROM pg_extension e, pg_namespace s
            WHERE e.extname = 'lake_replication' AND s.nspname = 'lake_replication';
            ROLLBACK;
            """) == 't'
        sql(setup + install.replace('preflight_installer', 'preflight_create_only'),
            rejected='installation requires provider-granted lake_replication_admin')
        sql(setup + 'REVOKE lake_replication_admin FROM preflight_installer;' + install,
            rejected='installation requires provider-granted lake_replication_admin')
        sql(setup + 'GRANT lake_replication_admin TO preflight_installer WITH INHERIT FALSE;' + install,
            rejected='installation requires provider-granted lake_replication_admin')
        sql(setup + '''REVOKE lake_replication_admin FROM preflight_installer;
                       CREATE ROLE preflight_installer_group NOLOGIN;
                       GRANT lake_replication_admin TO preflight_installer_group;
                       GRANT preflight_installer_group TO preflight_installer;'''
            + install + 'ROLLBACK;')
        sql(setup + install.replace('SCHEMA pg_catalog', 'SCHEMA public') + 'ROLLBACK;')
        assert sql(setup + '''CREATE ACCESS METHOD preflight_heap TYPE TABLE HANDLER heap_tableam_handler;
                              SET LOCAL default_table_access_method = preflight_heap;
                              SET LOCAL default_tablespace = pg_default;''' + install + '''
            SELECT am.amname = 'heap' AND c.reltablespace = 0
                   AND (SELECT install_tablespace = '' FROM lake_replication.test_heap)
            FROM pg_class c JOIN pg_am am ON am.oid = c.relam
            WHERE c.oid = 'lake_replication.test_heap'::regclass;
            ROLLBACK;
            ''') == 't'
        sql(setup + 'CREATE SCHEMA caller_owned AUTHORIZATION preflight_installer;' +
            install.replace('SCHEMA pg_catalog', 'SCHEMA caller_owned'),
            rejected='lake_replication extension must be installed in public or pg_catalog')
        sql(setup + 'CREATE SCHEMA lake_replication AUTHORIZATION preflight_installer;' + install,
            rejected='lake_replication control schema already exists')
        sql(setup + 'GRANT CREATE ON SCHEMA extension_base TO preflight_installer;' + install,
            rejected='unsafe ownership or CREATE grants on schema extension_base')
        sql(setup + 'GRANT EXECUTE ON FUNCTION extension_base.register_worker(text,regproc) TO PUBLIC;' + install,
            rejected='unsafe pg_extension_base worker registration function')
        sql(setup + 'ALTER EXTENSION pg_extension_base DROP FUNCTION extension_base.register_worker(text,regproc);'
            + install, rejected='unsafe pg_extension_base worker registration function')
        sql(setup + 'ALTER EXTENSION pg_extension_base DROP SCHEMA extension_base;' + install,
            rejected='unsafe pg_extension_base worker registration function')
        sql(setup + '''CREATE OR REPLACE FUNCTION extension_base.register_worker(text, regproc DEFAULT NULL)
                       RETURNS bigint LANGUAGE c AS '$libdir/plpgsql', 'plpgsql_call_handler';'''
            + install, rejected='unsafe pg_extension_base worker registration function')
        sql(setup + '''DROP EXTENSION btree_gist; SET ROLE preflight_create_only;
                       CREATE EXTENSION btree_gist; RESET ROLE;''' + install,
            rejected='unsafe provider dependency btree_gist')
        for grant in ('SELECT ON TABLES', 'USAGE ON SEQUENCES', 'EXECUTE ON FUNCTIONS',
                      'USAGE ON TYPES', 'CREATE ON SCHEMAS'):
            sql(setup + f'ALTER DEFAULT PRIVILEGES GRANT {grant} TO preflight_installer;' + install,
                rejected='unsafe default privileges for lake_replication object owner')
        sql(setup + 'ALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;'
            + install + 'ROLLBACK;')
        sql(setup.replace('BEGIN;', 'BEGIN ISOLATION LEVEL REPEATABLE READ;') + install,
            rejected='trusted installation requires READ COMMITTED isolation', sqlstate='25001')
        script_path = extensions / 'lake_replication--1.0.sql'
        script = script_path.read_text()
        # Pause at entry to the trusted script. The actual authorization and
        # shared role guards run unmodified after the provider commits.
        script_path.write_text(f'SELECT pg_catalog.pg_advisory_xact_lock({INSTALL_BARRIER});\n' + script)
        try:
            exercise_concurrent_revoke(sql, command, setup, extension_path)
        finally:
            script_path.write_text(script)
        exercise_cross_database(sql, setup, extension_path + allow_install + prerequisites,
                                extension_path + install)


def exercise_concurrent_revoke(sql, command, setup, extension_path):
    install = """
        SET SESSION AUTHORIZATION preflight_installer;
        CREATE EXTENSION lake_replication WITH SCHEMA pg_catalog;
    """
    denied = 'installation requires provider-granted lake_replication_admin'
    sql(setup + 'COMMIT;')
    try:
        with ThreadPoolExecutor(max_workers=1) as executor, closing(Session(command)) as provider:
            provider.query("SET statement_timeout = '10s';")
            provider_pid = int(provider.query('SELECT pg_backend_pid();')[0])
            provider.query(f'BEGIN; SELECT pg_advisory_xact_lock({INSTALL_BARRIER});')
            installing = executor.submit(sql, extension_path + """
                SET statement_timeout = '10s';
                SET application_name = 'lake_preflight_revoke_install';
                BEGIN ISOLATION LEVEL READ COMMITTED;
                SET SESSION AUTHORIZATION preflight_installer;
                CREATE SCHEMA preflight_install_marker;
                CREATE EXTENSION lake_replication WITH SCHEMA pg_catalog;
                COMMIT;
            """, rejected=denied)
            try:
                deadline = time.monotonic() + 5
                while sql(f"""
                    SELECT EXISTS (
                        SELECT FROM pg_stat_activity
                        WHERE application_name = 'lake_preflight_revoke_install'
                          AND wait_event = 'advisory'
                          AND {provider_pid} = ANY(pg_blocking_pids(pid))
                    );
                """) != 't':
                    if installing.done():
                        installing.result()
                        raise AssertionError('installer completed before the provider revoked its grant')
                    if time.monotonic() >= deadline:
                        raise AssertionError('installer did not reach the trusted script barrier')
                    time.sleep(0.02)
                provider.query('REVOKE lake_replication_admin FROM preflight_installer; COMMIT;')
                installing.result(timeout=12)
            finally:
                provider.query('ROLLBACK;')

        assert sql("""
            SELECT NOT pg_has_role('preflight_installer', 'lake_replication_admin', 'USAGE')
               AND NOT EXISTS (SELECT FROM pg_extension WHERE extname = 'lake_replication')
               AND to_regnamespace('lake_replication') IS NULL
               AND to_regnamespace('preflight_install_marker') IS NULL
               AND (SELECT count(*) FROM pg_extension
                    WHERE extname IN ('pg_lake', 'dblink', 'pg_extension_base', 'btree_gist')) = 4
               AND to_regrole('lake_replication_worker') IS NULL
               AND to_regrole('lake_replication_native_operator') IS NULL;
        """) == 't'
        sql('GRANT lake_replication_admin TO preflight_installer;')
        assert sql(extension_path + install + 'SELECT count(*) FROM lake_replication.test_heap;') == '1'
    finally:
        sql(r"""
            DROP EXTENSION IF EXISTS lake_replication;
            DROP EXTENSION pg_lake, dblink, pg_extension_base, btree_gist;
            DROP SCHEMA IF EXISTS preflight_install_marker;
            SELECT format('REVOKE CREATE ON DATABASE %I FROM preflight_installer, preflight_create_only',
                          current_database()) \gexec
            DROP ROLE IF EXISTS lake_replication_admin, lake_replication_worker,
                lake_replication_native_operator, preflight_installer, preflight_create_only;
        """)
    print('PASS concurrent trusted install detects committed revoke, rolls back and retries after regrant')


def exercise_cross_database(sql, setup, peer_setup, install):
    peer = 'lake_shared_role_preflight_peer'
    logins = ('preflight_installer', 'preflight_worker', 'preflight_operator')
    access = """
        SET ROLE {login};
        SELECT count(*) FROM lake_replication.test_heap;
    """
    role_oids = 'SELECT oid FROM pg_roles WHERE rolname IN (' + ', '.join(
        f"'{role}'" for role in SHARED_ROLES) + ') ORDER BY rolname;'
    ownership = """
        SELECT e.extowner = 'preflight_installer'::regrole AND s.nspowner = current_user::regrole
        FROM pg_extension e, pg_namespace s
        WHERE e.extname = 'lake_replication' AND s.nspname = 'lake_replication';
    """
    cleanup_original = r"""
        DROP EXTENSION IF EXISTS lake_replication;
        DROP EXTENSION pg_lake, dblink, pg_extension_base, btree_gist;
        SELECT format('REVOKE CREATE ON DATABASE %I FROM preflight_installer, preflight_create_only',
                      current_database()) \gexec
        DROP ROLE lake_replication_admin, lake_replication_worker, lake_replication_native_operator,
            preflight_installer, preflight_create_only, preflight_worker, preflight_operator;
    """

    sql(f'CREATE DATABASE {peer} TEMPLATE template0;')
    prepared = False
    try:
        sql(setup + """
            CREATE ROLE preflight_worker LOGIN;
            CREATE ROLE preflight_operator LOGIN;
        """ + install + """
            GRANT lake_replication_worker TO preflight_worker;
            GRANT lake_replication_native_operator TO preflight_operator;
            COMMIT;
        """)
        prepared = True
        first_oids = sql(role_oids)
        assert len(first_oids.splitlines()) == len(SHARED_ROLES), first_oids
        assert sql(ownership) == 't'

        sql(peer_setup, database=peer)
        sql('BEGIN; GRANT lake_replication_native_operator TO preflight_operator WITH ADMIN OPTION;'
            + install + 'COMMIT;', database=peer,
            rejected='unsafe membership grant on shared role lake_replication_native_operator')
        sql(install, database=peer)
        assert sql(role_oids, database=peer) == first_oids
        assert sql(ownership, database=peer) == 't'
        for database in (None, peer):
            for login in logins:
                assert sql(access.format(login=login), database=database) == '1'

        # A provider revoke in the peer immediately removes inherited access
        # in both databases. The existing extensions retain their owners.
        sql('BEGIN; ' + ''.join(f'REVOKE {role} FROM {login};' for role, login in zip(SHARED_ROLES, logins))
            + 'COMMIT;', database=peer)
        for database in (None, peer):
            for login in logins:
                sql(access.format(login=login), database=database, rejected='permission denied for schema lake_replication')
            assert sql(ownership, database=database) == 't'
        sql('DROP EXTENSION lake_replication;', database=peer)
        sql(install, database=peer, rejected='installation requires provider-granted lake_replication_admin')
        assert sql("""
            SELECT NOT EXISTS (SELECT FROM pg_extension WHERE extname = 'lake_replication')
               AND to_regnamespace('lake_replication') IS NULL;
        """, database=peer) == 't'
        assert sql(ownership) == 't'

        sql('BEGIN; ' + ''.join(f'GRANT {role} TO {login};' for role, login in zip(SHARED_ROLES, logins)) + 'COMMIT;')
        sql(install, database=peer)
        for database in (None, peer):
            for login in logins:
                assert sql(access.format(login=login), database=database) == '1'
            assert sql(role_oids, database=database) == first_oids
            assert sql(ownership, database=database) == 't'
    finally:
        try:
            sql(f'DROP DATABASE {peer};')
        finally:
            if prepared:
                sql(cleanup_original)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('connection', help='disposable PostgreSQL cluster without the extension installed')
    exercise(parser.parse_args().connection)
