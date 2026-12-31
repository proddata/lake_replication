"""Check managed streaming configuration with a local PostgreSQL 18 logical slot."""
import argparse
import json
from pathlib import Path
import subprocess
import time


ROOT = Path(__file__).resolve().parents[2]
ADMIN = 'stream_config_admin'
WORKER = 'stream_config_worker'
OUTSIDER = 'stream_config_outsider'
SLOT = 'lake_stream_configuration'
SCOPE = 'lake_direct_1'
CONFIGURE = 'lake_replication.configure_native_streaming'
SETTINGS = {
    'step_bytes': 65536, 'extent_bytes': 131072, 'subscription_bytes': 1048576,
    'filesystem_bytes': 2097152, 'min_free_bytes': 65536,
}
PINNED = {
    'root': '/fixture/data', 'registry': '/fixture/registry',
    'root_device': 1, 'root_inode': 2, 'registry_device': 1, 'registry_inode': 3,
}
STREAM_FUNCTIONS = (
    'stream_begin(pg_lsn)', 'stream_apply(jsonb)',
    'stream_finish(pg_lsn,pg_lsn,pg_lsn,bigint,bigint,bigint,text)',
    'stream_advance(pg_lsn)', 'stream_predecessor(bigint,bigint)', 'stream_retire(bigint)',
)


def exercise(connection):
    if not __debug__:
        raise RuntimeError('stream configuration fixture requires Python assertions')
    psql = ['psql', '-XAtqw', '-v', 'ON_ERROR_STOP=1', '-v', 'VERBOSITY=verbose', '--dbname', connection]

    def sql(statement, *, role=None, error=None):
        if role:
            statement = f'SET SESSION AUTHORIZATION {role};\n' + statement
        result = subprocess.run(psql, input=statement, text=True, capture_output=True, timeout=10)
        if error:
            assert result.returncode and error in result.stderr, (statement, result.stderr)
        else:
            assert result.returncode == 0, (statement, result.stderr)
        return result.stdout.strip()

    def configure(enabled=True, settings=None, subscription=1):
        args = f'{subscription},{str(enabled).lower()}'
        if settings is not None:
            args += f",'{json.dumps(settings)}'::jsonb"
        return f'SELECT {CONFIGURE}({args});'

    prototype = (ROOT / 'experiments/wal_direct/install.sql').read_text()
    control = prototype[prototype.index('CREATE TABLE lake_direct.stream'):
                        prototype.index('CREATE TABLE lake_direct.mapping')]
    control = control.replace('lake_direct', SCOPE)
    writer = (ROOT / 'extensions/lake_replication/native-publication.sql').read_text()
    stream_functions = writer[writer.index('CREATE TABLE __control__.stream_transaction'):
                              writer.index('REVOKE ALL ON FUNCTION __control__.stream_predecessor(bigint,bigint) FROM PUBLIC;')]
    stream_functions = stream_functions.replace('__control__', SCOPE).replace('__subscription__', '1')
    ownership = (ROOT / 'migrations/0036_native_ownership.sql').read_text()
    publication_tables = ownership[ownership.index('CREATE FUNCTION lake_replication.native_publication_tables'):
                                   ownership.index('CREATE FUNCTION lake_replication.guard_native_publication')]
    configuration = (ROOT / 'extensions/lake_replication/native-stream-configuration.sql').read_text()
    configuration = configuration[configuration.index('CREATE TABLE lake_replication.native_stream_configuration'):]

    # The PostgreSQL filesystem helper is the only configuration function stubbed.
    # This fixture uses real cluster, publication, slot and control receipt identities.
    sql(f"""
        BEGIN;
        CREATE SCHEMA lake_replication;
        CREATE SCHEMA {SCOPE};
        CREATE SCHEMA mirror;
        CREATE TABLE public.source(id bigint PRIMARY KEY);
        CREATE PUBLICATION stream_config_pub FOR TABLE public.source;
        DO $$ BEGIN
            IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='lake_replication_admin') THEN
                CREATE ROLE lake_replication_admin;
            END IF;
        END $$;
        CREATE ROLE {ADMIN};
        CREATE ROLE {WORKER};
        CREATE ROLE {OUTSIDER};
        GRANT lake_replication_admin TO {ADMIN};
        GRANT USAGE ON SCHEMA lake_replication TO lake_replication_admin,{WORKER},{OUTSIDER};
        GRANT USAGE ON SCHEMA {SCOPE} TO {WORKER};
        CREATE TABLE lake_replication.sources (
            source_id bigint PRIMARY KEY, system_identifier numeric(20,0), database_oid oid, timeline bigint
        );
        CREATE TABLE lake_replication.subscriptions (
            subscription_id bigint PRIMARY KEY, source_id bigint REFERENCES lake_replication.sources,
            slot_name name, publication_names text[]
        );
        CREATE TABLE lake_replication.native_registration (
            subscription_id bigint PRIMARY KEY REFERENCES lake_replication.subscriptions ON DELETE CASCADE,
            worker_oid oid, running boolean, generation bigint, publication_strategy text,
            slot_state text, control_namespace oid, slot_name name, publication name, publication_oid oid,
            source_tables oid[], system_identifier numeric(20,0), database_oid oid, timeline bigint, target_schema name
        );
        CREATE TABLE lake_replication.service_status (
            subscription_id bigint PRIMARY KEY, desired_state text, state text, supervisor_pid bigint,
            native_spill_sample jsonb
        );
        CREATE TABLE lake_replication.worker_launch_config (
            subscription_id bigint PRIMARY KEY, desired_state text, publication_mode text, native_failure text,
            config_generation bigint, slot_name text, publication_name text, source_database text,
            destination_database text, source_address text, destination_address text, destination_schema text
        );
        CREATE TABLE lake_replication.native_publication_fence (id boolean PRIMARY KEY);
        INSERT INTO lake_replication.native_publication_fence VALUES (true);
        {publication_tables}
        INSERT INTO lake_replication.sources
        SELECT 1,(pg_control_system()).system_identifier::numeric,
            (SELECT oid FROM pg_database WHERE datname=current_database()),(pg_control_checkpoint()).timeline_id;
        INSERT INTO lake_replication.subscriptions VALUES (1,1,'{SLOT}',ARRAY['stream_config_pub']);
        INSERT INTO lake_replication.native_registration
        SELECT 1,'{WORKER}'::regrole,false,1,'ordered','ready','{SCOPE}'::regnamespace,'{SLOT}',
            'stream_config_pub',(SELECT oid FROM pg_publication WHERE pubname='stream_config_pub'),
            ARRAY['public.source'::regclass::oid],system_identifier,database_oid,timeline,'mirror'
        FROM lake_replication.sources;
        INSERT INTO lake_replication.service_status VALUES (1,'stopped','stopped',NULL,'{{"old":true}}');
        INSERT INTO lake_replication.worker_launch_config
        VALUES (1,'stopped','native',NULL,1,'{SLOT}','stream_config_pub',current_database(),
            current_database(),'local','local','mirror');
        CREATE FUNCTION lake_replication.provision_native_spill(bigint,bigint,bigint)
            RETURNS jsonb LANGUAGE sql AS $$ SELECT '{json.dumps(PINNED)}'::jsonb $$;
        REVOKE ALL ON FUNCTION lake_replication.provision_native_spill(bigint,bigint,bigint) FROM PUBLIC;
        {control}
        {stream_functions}
        REVOKE ALL ON ALL FUNCTIONS IN SCHEMA {SCOPE} FROM PUBLIC;
        {configuration}
        COMMIT;
    """)
    try:
        sql(f"SELECT lsn FROM pg_create_logical_replication_slot('{SLOT}','pgoutput');")
        sql(f"""
            INSERT INTO {SCOPE}.stream
                (id,slot_name,publication,system_identifier,database_oid,timeline,published_lsn,replay_lsn)
            SELECT 1,n.slot_name,n.publication,n.system_identifier::text,n.database_oid,n.timeline,
                s.confirmed_flush_lsn,s.confirmed_flush_lsn
            FROM lake_replication.native_registration n
            JOIN pg_replication_slots s USING (slot_name);
        """)
        verify_configuration(sql, configure)
        verify_active_slot(connection, sql, configure)
    finally:
        sql(f"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name='{SLOT}';")
        sql(f'DROP OWNED BY {ADMIN},{WORKER},{OUTSIDER}; DROP ROLE {ADMIN},{WORKER},{OUTSIDER};')
    print('PASS native streaming SQL configuration, authorization, replay boundary, and rollback')


def verify_configuration(sql, configure):
    for role in (WORKER, OUTSIDER):
        sql(configure(), role=role, error='42501:')
        sql('SELECT lake_replication.provision_native_spill(65536,1048576,2097152);',
            role=role, error='42501:')
    for settings in (
        [], {'root': '/untrusted'}, {'step_bytes': 0}, {'extent_bytes': -1},
        {'filesystem_bytes': 1.5}, {'subscription_bytes': '1048576'},
        {'min_free_bytes': 9223372036854775808}, {'min_free_bytes': None},
        {**SETTINGS, 'step_bytes': SETTINGS['extent_bytes'] * 2},
        {**SETTINGS, 'subscription_bytes': (1 << 30) + 1},
    ):
        sql(configure(settings=settings), role=ADMIN, error='22023:')
    sql(configure(subscription=99), role=ADMIN, error='55000:')

    def refuse(change, *, enabled=True, error='55000:'):
        sql(f'BEGIN; {change} SET LOCAL ROLE {ADMIN}; {configure(enabled)} ROLLBACK;', error=error)

    for change in (
        "UPDATE lake_replication.service_status SET desired_state='running';",
        "UPDATE lake_replication.service_status SET state='running',supervisor_pid=pg_backend_pid();",
        "UPDATE lake_replication.worker_launch_config SET desired_state='running';",
        "UPDATE lake_replication.worker_launch_config SET publication_mode='journaled';",
        "UPDATE lake_replication.native_registration SET running=true;",
        "UPDATE lake_replication.native_registration SET publication_strategy='grouped';",
        "UPDATE lake_replication.native_registration SET slot_state='pending';",
        "UPDATE lake_replication.native_registration SET timeline=timeline+1;",
        f"ALTER SCHEMA {SCOPE} RENAME TO stale_control; CREATE SCHEMA {SCOPE};",
        f"UPDATE {SCOPE}.stream SET slot_name='stale_slot';",
        f"UPDATE {SCOPE}.stream SET published_lsn=published_lsn+1::numeric;",
        f"UPDATE {SCOPE}.stream SET published_lsn=published_lsn-1::numeric,replay_lsn=replay_lsn-1::numeric;",
    ):
        refuse(change)

    selector = f'{SCOPE}.stream_settings()'
    private = f"""CREATE FUNCTION {selector} RETURNS jsonb LANGUAGE sql
        AS $$ SELECT '{{"private":true}}'::jsonb $$;"""
    sql(private)
    private_definition = f"SELECT pg_get_functiondef('{selector}'::regprocedure);"
    original_definition = sql(private_definition)
    sql(configure(), role=ADMIN, error='55000:')
    sql(configure(False), role=ADMIN, error='55000:')
    assert sql(private_definition) == original_definition
    sql(f'DROP FUNCTION {selector};')
    signature_rows = ','.join(f"('{SCOPE}.{name}')" for name in STREAM_FUNCTIONS)
    grants = f"""SELECT count(*) FROM (VALUES {signature_rows}) f(signature)
        WHERE has_function_privilege('{WORKER}',signature,'EXECUTE');"""
    receipt = f"""SELECT to_jsonb(s),r.confirmed_flush_lsn
        FROM {SCOPE}.stream s JOIN pg_replication_slots r USING (slot_name);"""
    original_receipt = sql(receipt)
    policy_rows = 'SELECT count(*) FROM lake_replication.native_stream_configuration;'
    old_sample = 'SELECT native_spill_sample IS NOT NULL FROM lake_replication.service_status;'
    assert sql(grants) == '0'
    assert sql(policy_rows) == '0'
    assert sql(f"SELECT to_regprocedure('{selector}') IS NULL;") == 't'

    enabled = configure(settings=SETTINGS)
    sql(f'BEGIN; SET LOCAL ROLE {ADMIN}; {enabled} ROLLBACK;')
    assert sql(grants) == '0'
    assert sql(policy_rows) == '0'
    assert sql(old_sample) == 't'
    assert sql(f"SELECT to_regprocedure('{selector}') IS NULL;") == 't'

    sql(enabled, role=ADMIN)
    assert sql(grants) == str(len(STREAM_FUNCTIONS))
    assert sql(policy_rows) == '1'
    assert sql(old_sample) == 'f'
    settings = json.loads(sql(f'SELECT {selector};', role=WORKER))
    assert settings == PINNED | SETTINGS, settings
    sql(f'SELECT {selector};', role=OUTSIDER, error='42501:')
    assert sql(receipt) == original_receipt
    sql('SELECT count(*) FROM lake_replication.native_stream_configuration;', role=WORKER, error='42501:')
    sql("UPDATE lake_replication.native_registration SET publication_strategy='grouped';",
        error='55000: configured native streaming requires the bound ordered control')
    sql(f'BEGIN; DROP FUNCTION {selector}; UPDATE lake_replication.native_registration SET running=true;',
        error='55000: configured native streaming requires the bound ordered control')
    changed_binding = json.dumps({**PINNED, 'root_inode': PINNED['root_inode'] + 1})
    refuse(f"""CREATE OR REPLACE FUNCTION lake_replication.provision_native_spill(bigint,bigint,bigint)
        RETURNS jsonb LANGUAGE sql AS $$ SELECT '{changed_binding}'::jsonb $$;""")

    refuse(f"UPDATE {SCOPE}.stream SET published_lsn=published_lsn+1::numeric;", enabled=False)
    disable = configure(False)
    sql(f'BEGIN; SET LOCAL ROLE {ADMIN}; {disable} ROLLBACK;')
    assert sql(grants) == str(len(STREAM_FUNCTIONS))
    assert sql(policy_rows) == '1'
    assert json.loads(sql(f'SELECT {selector};', role=WORKER)) == settings

    sql(disable, role=ADMIN)
    assert sql(grants) == '0'
    assert sql(policy_rows) == '0'
    assert sql(f"SELECT to_regprocedure('{selector}') IS NULL;") == 't'
    assert sql(receipt) == original_receipt

    sql(configure())
    assert sql(grants) == str(len(STREAM_FUNCTIONS))
    defaults = json.loads(sql(f'SELECT {selector};', role=WORKER))
    assert {key: defaults[key] for key in PINNED} == PINNED
    assert all(type(defaults[key]) is int and defaults[key] > 0 for key in SETTINGS)
    sql(disable, role=ADMIN)


def verify_active_slot(connection, sql, configure):
    receiver = subprocess.Popen(
        ['pg_recvlogical', '--dbname', connection, '--start', '--slot', SLOT, '--file=-',
         '--no-loop', '--status-interval=0', '--option=proto_version=1', '--option=publication_names=stream_config_pub'],
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True,
    )
    try:
        deadline = time.monotonic() + 5
        while sql(f"SELECT active FROM pg_replication_slots WHERE slot_name='{SLOT}';") != 't':
            if receiver.poll() is not None:
                raise RuntimeError('pg_recvlogical exited: ' + receiver.stderr.read())
            if time.monotonic() >= deadline:
                raise RuntimeError('pg_recvlogical did not acquire the fixture slot')
            time.sleep(0.02)
        sql(configure(), role=ADMIN, error='55000:')
    finally:
        if receiver.poll() is None:
            receiver.terminate()
        try:
            receiver.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            receiver.kill()
            receiver.communicate(timeout=5)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('connection', help='disposable PostgreSQL 18 database with wal_level=logical')
    exercise(parser.parse_args().connection)
