"""Exercise private schema boundary proof and transactional cutover on PostgreSQL 18 heaps."""
import argparse
from pathlib import Path
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'tests/push_capture'))
from session import Session

STATUS = 'lake_replication.native_schema_status'
CHECK = 'lake_replication.check_native_nullable_append'
PROVE = 'lake_replication.prove_native_schema_boundary'
SLOT = 'lake_schema_status_guard'


def exercise(connection):
    def sql(statement, *, check=True):
        return subprocess.run(
            ['psql', '-XAtq', '-v', 'ON_ERROR_STOP=1', '--dbname', connection],
            input=statement, text=True, check=check, capture_output=True,
        )

    def assert_status(expected, change='', *, sub=1, issue='', columns='{}'):
        result = sql(f'''BEGIN; {change}
            SELECT status,'{issue}'='' OR '{issue}'=ANY(issues),nullable_append_columns
            FROM {STATUS}({sub}); ROLLBACK;''', check=False)
        assert result.returncode == 0, result.stderr
        assert result.stdout.strip() == f'{expected}|t|{columns}', result.stdout

    prototype = (ROOT / 'experiments/wal_direct/install.sql').read_text()
    control = prototype[prototype.index('CREATE SCHEMA'):prototype.index('CREATE FUNCTION lake_direct.apply_payload')]
    control += prototype[prototype.index('CREATE TABLE lake_direct.snapshot_tables'):
                         prototype.index('CREATE FUNCTION lake_direct.bootstrap')]
    control = control.replace('lake_direct', 'lake_direct_1')
    ownership = (ROOT / 'migrations/0036_native_ownership.sql').read_text()
    publication_tables = ownership[ownership.index('CREATE FUNCTION lake_replication.native_publication_tables'):
                                   ownership.index('CREATE FUNCTION lake_replication.guard_native_publication')]
    setup = '''CREATE SCHEMA lake_replication;
        DO $$ BEGIN
            IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='lake_replication_admin') THEN
                CREATE ROLE lake_replication_admin;
            END IF;
        END $$;
        CREATE ROLE schema_status_admin;
        CREATE ROLE schema_status_unbound;
        GRANT lake_replication_admin TO schema_status_admin;
        GRANT USAGE ON SCHEMA lake_replication TO lake_replication_admin,schema_status_unbound;
        CREATE TABLE lake_replication.native_registration (
            subscription_id bigint PRIMARY KEY, control_namespace oid, target_namespace oid,
            target_schema name, publication_oid oid, publication name, source_tables oid[],
            running boolean DEFAULT false, generation bigint DEFAULT 1, slot_state text DEFAULT 'ready',
            slot_name name, system_identifier numeric(20,0), database_oid oid, timeline bigint);
        CREATE TABLE lake_replication.service_status (
            subscription_id bigint PRIMARY KEY, desired_state text, state text, supervisor_pid bigint);
        CREATE TABLE lake_replication.worker_launch_config (
            subscription_id bigint PRIMARY KEY, publication_mode text, desired_state text, native_failure text,
            config_generation bigint, slot_name text, publication_name text, destination_schema text,
            source_database text, destination_database text);
        CREATE TABLE lake_replication.native_publication_fence (id boolean PRIMARY KEY);
        INSERT INTO lake_replication.native_publication_fence VALUES (true);
        CREATE TABLE lake_replication.native_target_identity (target_oid oid PRIMARY KEY, subscription_id bigint);
        CREATE SCHEMA mirror;
        CREATE TABLE public.source(id bigint PRIMARY KEY, value text);
        CREATE TABLE mirror.source(id bigint NOT NULL, value text);
        CREATE PUBLICATION schema_status FOR TABLE public.source;
        INSERT INTO lake_replication.native_registration
            (subscription_id,control_namespace,target_namespace,target_schema,publication_oid,publication,source_tables,
             slot_name,system_identifier,database_oid,timeline)
        SELECT 1,'lake_direct_1'::regnamespace,'mirror'::regnamespace,'mirror',p.oid,p.pubname,
            ARRAY['public.source'::regclass::oid], 'lake_schema_status_guard',
            (pg_control_system()).system_identifier::numeric,
            (SELECT oid FROM pg_database WHERE datname=current_database()), (pg_control_checkpoint()).timeline_id
        FROM pg_publication p WHERE p.pubname='schema_status';
        INSERT INTO lake_replication.native_registration(subscription_id) VALUES (2);
        INSERT INTO lake_replication.service_status VALUES (1,'stopped','stopped',NULL);
        INSERT INTO lake_replication.worker_launch_config VALUES (
            1,'native','stopped',NULL,1,'lake_schema_status_guard','schema_status','mirror',
            current_database(),current_database());
        INSERT INTO lake_direct_1.mapping
        SELECT 'public.source','mirror.source',lake_direct_1.descriptor('public.source'),
            lake_direct_1.shape('public.source'),lake_direct_1.shape('mirror.source');
        INSERT INTO lake_replication.native_target_identity VALUES ('mirror.source'::regclass,1);'''
    status = (ROOT / 'extensions/lake_replication/native-schema-status.sql').read_text()
    result = sql(setup.replace('CREATE SCHEMA mirror;', control + '\nCREATE SCHEMA mirror;')
                 + '\n' + publication_tables + status, check=False)
    assert result.returncode == 0, result.stderr

    try:
        assert_status('unchanged', 'SET TRANSACTION READ ONLY; SET LOCAL ROLE schema_status_admin;')
        denied = sql(f'SET ROLE schema_status_unbound; SELECT * FROM {STATUS}(1);', check=False)
        assert denied.returncode and 'permission denied for function native_schema_status' in denied.stderr, denied
        assert_status('unregistered', sub=99)
        assert_status('not_activated', sub=2)
        assert_status('not_activated', 'DELETE FROM lake_direct_1.mapping; '
                      'DELETE FROM lake_replication.native_target_identity;')
        assert_status('invalid_control', 'DELETE FROM lake_direct_1.mapping;', issue='mapping_sources')
        assert_status('invalid_control', 'ALTER SCHEMA lake_direct_1 RENAME TO stale_control; '
                      'CREATE SCHEMA lake_direct_1 AUTHORIZATION schema_status_unbound;', issue='control_identity')
        assert_status('invalid_control', 'ALTER FUNCTION lake_direct_1.shape(regclass) '
                      'RENAME TO old_shape;', issue='control_identity')

        assert_status('nullable_append_candidate', 'ALTER TABLE public.source ADD COLUMN note text, '
                      'ADD COLUMN count integer;', issue='source_descriptor_changed', columns='{note,count}')
        append = 'ALTER TABLE public.source ADD COLUMN note text; '
        assert_status('drift', 'ALTER TABLE public.source ADD COLUMN note text DEFAULT \'filled\';',
                      issue='source_shape_changed')
        assert_status('drift', 'ALTER TABLE public.source ADD COLUMN note text DEFAULT \'filled\'; '
                      'ALTER TABLE public.source ALTER COLUMN note DROP DEFAULT;', issue='source_shape_changed')
        assert_status('drift', 'ALTER TABLE public.source ADD COLUMN note text NOT NULL;', issue='source_shape_changed')
        assert_status('drift', 'ALTER TABLE public.source ADD COLUMN note bigint GENERATED ALWAYS AS (id) STORED;',
                      issue='source_shape_changed')
        assert_status('drift', 'ALTER TABLE public.source ADD COLUMN note int[];')
        for invalid in ('numeric', 'numeric(39,0)', 'numeric(3,4)', 'numeric(8,-1)', 'json'):
            assert_status('drift', f'ALTER TABLE public.source ADD COLUMN note {invalid};')
        assert_status('drift', 'ALTER TABLE public.source ADD COLUMN note text COLLATE "C";')
        assert_status('nullable_append_candidate', 'ALTER TABLE public.source ADD COLUMN note numeric(38,2);',
                      columns='{note}')
        assert_status('drift', append + 'ALTER TABLE public.source DROP COLUMN note;')
        assert_status('drift', append + 'ALTER TABLE public.source RENAME COLUMN value TO label;')
        assert_status('drift', append + 'ALTER TABLE public.source ALTER COLUMN value TYPE varchar(32);')
        assert_status('drift', append + 'ALTER TABLE public.source REPLICA IDENTITY FULL;')
        assert_status('drift', append + 'ALTER TABLE public.source ADD CHECK (id > 0);')
        assert_status('drift', append + 'ALTER TABLE public.source ENABLE ROW LEVEL SECURITY;',
                      issue='source_contract_changed')
        assert_status('drift', append + 'ALTER TABLE mirror.source ADD COLUMN note text;', issue='target_shape_changed')
        assert_status('drift', append + 'ALTER PUBLICATION schema_status SET (publish=\'insert\');',
                      issue='publication_changed')
        assert_status('drift', 'ALTER TABLE mirror.source RENAME TO other;', issue='target_identity_changed')
        assert_status('drift', 'DROP TABLE mirror.source; CREATE TABLE mirror.source(id bigint, value text);',
                      issue='target_missing')
        assert_status('drift', 'DROP TABLE public.source; CREATE TABLE public.source(id bigint PRIMARY KEY, value text);',
                      issue='source_missing')
        assert_status('unchanged')

        sql(f"SELECT lsn FROM pg_create_logical_replication_slot('{SLOT}','pgoutput');")
        sql("INSERT INTO public.source VALUES (1,'old'); INSERT INTO mirror.source VALUES (1,'old');")
        sql(f"""SELECT count(*) FROM pg_logical_slot_get_binary_changes(
            '{SLOT}',NULL,NULL,'proto_version','1','publication_names','schema_status');""")
        boundary = sql(f"SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='{SLOT}';").stdout.strip()
        sql(f"""INSERT INTO lake_direct_1.stream
            (id,slot_name,publication,system_identifier,database_oid,timeline,published_lsn,replay_lsn)
            SELECT 1,slot_name,publication,system_identifier::text,database_oid,timeline,'{boundary}','{boundary}'
            FROM lake_replication.native_registration WHERE subscription_id=1;
            INSERT INTO lake_direct_1.snapshot_state VALUES (1,'fixture','{boundary}',0,0,1);""")

        oid_key = "('public.source'::regclass::oid::bigint-2147483648)::integer"
        advisory = f'SELECT pg_advisory_lock(0x4C534243,{oid_key});'

        def assert_guard(change='', *, error='', fence=advisory, role='schema_status_admin', isolation='READ COMMITTED',
                         expected_boundary=boundary):
            result = sql(f"""BEGIN ISOLATION LEVEL {isolation}; SET LOCAL statement_timeout='5s';
                {change} {fence}
                SET LOCAL ROLE {role};
                SELECT nullable_append_columns FROM {CHECK}(1,'{expected_boundary}');
                ROLLBACK;""", check=False)
            if error:
                assert result.returncode and error in result.stderr, result
                return
            assert result.returncode == 0, result.stderr
            assert result.stdout.strip() == '{note}', result.stdout

        assert_guard(append)
        assert_guard(append, fence='', error='requires the writer fence')
        assert_guard(append, fence=advisory.replace('pg_advisory_lock(', 'pg_advisory_xact_lock_shared('),
                     error='requires the writer fence')
        assert_guard(append, role='schema_status_unbound', error=f'permission denied for function {CHECK.split(".")[-1]}')
        assert_guard(append, isolation='REPEATABLE READ', error='requires READ COMMITTED')
        assert_guard(append, expected_boundary='0/1', error='at the verified boundary')
        assert_guard(append + "UPDATE lake_direct_1.stream SET published_lsn='0/1', replay_lsn='0/1';"
                     "UPDATE lake_direct_1.snapshot_state SET consistent_lsn='0/1';",
                     expected_boundary='0/1', error='at the verified boundary')
        assert_guard(append + "UPDATE lake_replication.service_status SET state='running';",
                     error='requires a stopped service')
        assert_guard(append + "UPDATE lake_replication.worker_launch_config SET native_failure='resync_required';",
                     error='requires a healthy stopped launch')
        assert_guard(append + "UPDATE lake_replication.native_registration SET generation=2;",
                     error='requires the original stopped registration')
        assert_guard(append + "DELETE FROM lake_direct_1.snapshot_state;", error='at the verified boundary')
        assert_guard(append + "UPDATE lake_direct_1.stream SET replay_lsn=NULL;", error='at the verified boundary')
        assert_guard(append + "UPDATE lake_direct_1.stream SET slot_name='other';", error='at the verified boundary')
        assert_guard(append + "ALTER TABLE mirror.source ADD COLUMN extra text;", error='no other frozen schema drift')
        assert_guard(append + "ALTER TABLE public.source RENAME COLUMN value TO moved;",
                     error='no other frozen schema drift')
        assert_guard(error='requires a nullable append')

        second_source = """
            CREATE TABLE public.other(id bigint PRIMARY KEY, value text);
            CREATE TABLE mirror.other(id bigint NOT NULL, value text);
            ALTER PUBLICATION schema_status ADD TABLE public.other;
            UPDATE lake_replication.native_registration
            SET source_tables=ARRAY(SELECT prrelid FROM pg_publication_rel ORDER BY prrelid)
            WHERE subscription_id=1;
            INSERT INTO lake_direct_1.mapping
            SELECT 'public.other','mirror.other',lake_direct_1.descriptor('public.other'),
                lake_direct_1.shape('public.other'),lake_direct_1.shape('mirror.other');
            INSERT INTO lake_replication.native_target_identity VALUES ('mirror.other'::regclass,1);
        """
        second_fence = advisory + advisory.replace('public.source', 'public.other')
        assert_guard(append + second_source, error='requires the writer fence')
        assert_guard(append + second_source, fence=second_fence)
        assert_guard(append + second_source + "ALTER TABLE public.other RENAME COLUMN value TO moved;",
                     fence=second_fence, error='no other frozen schema drift')

        writer = Session(['psql', '-XqAt', '-v', 'ON_ERROR_STOP=1', '--dbname', connection])
        try:
            writer.query("BEGIN; INSERT INTO public.source VALUES (2,'pending');")
            assert_guard(error='could not obtain lock on relation')
            writer.query("ROLLBACK; BEGIN; SELECT FROM lake_replication.worker_launch_config FOR UPDATE;")
            assert_guard(error='could not obtain lock on row in relation "worker_launch_config"')
            writer.query("ROLLBACK; BEGIN; UPDATE lake_replication.native_publication_fence SET id=true;")
            assert_guard(error='could not obtain lock on row in relation "native_publication_fence"')
        finally:
            writer.close()

        def assert_proof(change='', *, error='', role=None, fence=advisory):
            assume_role = f'SET LOCAL ROLE {role};' if role else ''
            result = sql(f"""BEGIN; SET LOCAL statement_timeout='5s';
                {fence} {change} {assume_role}
                SELECT {PROVE}(1,'{boundary}'); ROLLBACK;""", check=False)
            if error:
                assert result.returncode and error in result.stderr, result
            else:
                assert result.returncode == 0, result.stderr

        assert_proof()
        assert_proof(fence='', error='requires the writer fence')
        assert_proof(role='schema_status_admin', error='permission denied for function prove_native_schema_boundary')
        assert_proof('SELECT pg_current_xact_id();', error='requires a fresh READ COMMITTED transaction')
        writer = Session(['psql', '-XqAt', '-v', 'ON_ERROR_STOP=1', '--dbname', connection])
        try:
            writer.query("BEGIN; INSERT INTO public.source VALUES (2,'in flight');")
            assert_proof(error='could not obtain lock on relation')
            writer.query('ROLLBACK')
        finally:
            writer.close()

        # This heap-only rehearsal owns both additions. The private proof is
        # run before DDL and the existing append guard runs before mirror DDL.
        def cutover(outcome):
            result = sql(f"""BEGIN; SET LOCAL statement_timeout='5s'; {advisory}
                SELECT {PROVE}(1,'{boundary}');
                LOCK TABLE ONLY mirror.source IN ACCESS EXCLUSIVE MODE NOWAIT;
                {append}
                SELECT nullable_append_columns FROM {CHECK}(1,'{boundary}');
                ALTER TABLE mirror.source ADD COLUMN note text;
                UPDATE lake_direct_1.mapping SET descriptor=lake_direct_1.descriptor(source_relation),
                    source_shape=lake_direct_1.shape(source_relation),
                    destination_shape=lake_direct_1.shape(destination_relation);
                SELECT status FROM {STATUS}(1);
                {outcome};""", check=False)
            assert result.returncode == 0, result.stderr
            assert result.stdout.strip().splitlines() == ['{note}', 'unchanged'], result.stdout

        cutover('ROLLBACK')
        assert_status('nullable_append_candidate', append, columns='{note}')
        cutover('COMMIT')
        assert_status('unchanged')
        rows = sql("SELECT id,value,note IS NULL FROM public.source; SELECT id,value,note IS NULL FROM mirror.source;")
        assert rows.stdout.splitlines() == ['1|old|t', '1|old|t'], rows.stdout

        sql("SET synchronous_commit=off; INSERT INTO public.source VALUES (3,'pending after receipt','new');")
        assert_proof(error='found pending output or could not decode its endpoint')

        positions = sql(f'''SELECT published_lsn,replay_lsn,confirmed_flush_lsn
            FROM lake_direct_1.stream JOIN pg_replication_slots USING (slot_name)
            WHERE slot_name='{SLOT}';''').stdout.strip()
        assert positions == '|'.join([boundary] * 3), (positions, boundary)
        assert_status('unchanged')

        # Establish a new fixture boundary to isolate the peek limits from
        # the pending source transaction in the preceding denial.
        sql(f"""SELECT count(*) FROM pg_logical_slot_get_binary_changes(
            '{SLOT}',NULL,NULL,'proto_version','1','publication_names','schema_status');""")
        boundary = sql(f"SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='{SLOT}';").stdout.strip()
        sql(f"UPDATE lake_direct_1.stream SET published_lsn='{boundary}',replay_lsn='{boundary}';")
        assert_proof()
        sql("""SELECT count(pg_logical_emit_message(false,'lake_replication.schema_cutover.v1','1'))
            FROM generate_series(1,1024);""")
        assert_proof(error='found pending output or could not decode its endpoint')
        sql(f"""DO $$ BEGIN
            WHILE pg_current_wal_insert_lsn()-'{boundary}'::pg_lsn <= 64*1024*1024 LOOP
                PERFORM pg_logical_emit_message(false,'fixture','advance WAL');
                PERFORM pg_switch_wal();
            END LOOP;
        END $$;""")
        assert_proof(error='exceeds its 64 MiB WAL scan limit')
        confirmed = sql(f"SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='{SLOT}';").stdout.strip()
        assert confirmed == boundary, (confirmed, boundary)
    finally:
        sql(f"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name='{SLOT}';")
        sql('DROP OWNED BY schema_status_admin,schema_status_unbound; '
            'DROP ROLE schema_status_admin,schema_status_unbound;')
    print('Frozen schema diagnostic, WAL boundary proof and transactional heap cutover passed')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('connection', help='disposable PostgreSQL 18 database with wal_level=logical')
    exercise(parser.parse_args().connection)
