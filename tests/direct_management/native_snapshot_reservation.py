#!/usr/bin/env python3
"""Run native snapshot reservation checks against an empty PostgreSQL database."""
import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import subprocess
import sys
import time
import uuid

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'tests/push_capture'))
from native_snapshot_exporter import Session, export_snapshot, import_sql
from native_snapshot_chunks import KEYS, read_chunk, sql_key, sql_literal


SOURCE = 'public.native_copy_fixture'


def exercise(psql, replication):
    setup = '''
        BEGIN;
        CREATE SCHEMA lake_replication;
        DO $$ BEGIN
            IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='lake_replication_admin') THEN
                CREATE ROLE lake_replication_admin;
            END IF;
        END $$;
        CREATE TABLE lake_replication.worker_launch_config (
            subscription_id bigint PRIMARY KEY, config_generation bigint, publication_mode text,
            desired_state text, native_failure text, source_database text, destination_database text,
            source_address text, destination_address text, slot_name text, publication_name text,
            destination_schema text
        );
        INSERT INTO lake_replication.worker_launch_config VALUES (
            1,1,'native','running',NULL,current_database(),current_database(),
            '127.0.0.1','127.0.0.1','native_copy_retained','native_copy_fixture_pub','native_copy_target');
        CREATE TABLE lake_replication.native_publication_fence (id boolean PRIMARY KEY);
        INSERT INTO lake_replication.native_publication_fence VALUES (true);
        CREATE TABLE lake_replication.service_status (subscription_id bigint PRIMARY KEY,desired_state text);
        INSERT INTO lake_replication.service_status VALUES (1,'running');
        CREATE TABLE lake_replication.subscriptions (
            subscription_id bigint PRIMARY KEY,source_id bigint,slot_name name,publication_names text[]
        );
        INSERT INTO lake_replication.subscriptions VALUES (1,1,'native_copy_retained',ARRAY['native_copy_fixture_pub']);
        CREATE TABLE lake_replication.sources (
            source_id bigint PRIMARY KEY,system_identifier numeric,database_oid oid,timeline bigint
        );
        INSERT INTO lake_replication.sources SELECT 1,(pg_control_system()).system_identifier,oid,
            (pg_control_checkpoint()).timeline_id FROM pg_database WHERE datname=current_database();
        CREATE TABLE lake_replication.native_registration (
            subscription_id bigint PRIMARY KEY, slot_state text, database_oid oid,
            worker_oid oid, publication_oid oid, publication name, source_tables oid[],
            slot_name name, generation bigint, running boolean, target_schema name, target_namespace oid,
            control_namespace oid, system_identifier numeric, timeline bigint
        );
        CREATE SCHEMA native_copy_target;
        CREATE SCHEMA lake_direct_1;
        CREATE TABLE lake_direct_1.stream(
            id int,slot_name name,publication name,system_identifier text,database_oid oid,timeline bigint,
            published_lsn pg_lsn,replay_lsn pg_lsn,commits bigint,publications bigint,last_digest text);
        CREATE TABLE lake_direct_1.mapping(
            source_relation regclass,destination_relation regclass,descriptor jsonb,source_shape jsonb,destination_shape jsonb);
        CREATE TABLE lake_direct_1.snapshot_state(
            id int,snapshot_name text,consistent_lsn pg_lsn,rows_copied bigint,input_bytes bigint,table_count bigint);
        CREATE TABLE lake_direct_1.snapshot_tables(source_relation oid,rows_copied bigint,input_bytes bigint);
        CREATE FUNCTION lake_direct_1.descriptor(regclass) RETURNS jsonb LANGUAGE sql AS 'SELECT to_jsonb($1::oid)';
        CREATE FUNCTION lake_direct_1.shape(regclass) RETURNS jsonb LANGUAGE sql AS 'SELECT to_jsonb($1::oid)';
        CREATE TABLE lake_replication.native_target_identity (subscription_id bigint,target_oid oid);
        CREATE FUNCTION lake_replication.lock_insert_group_targets(regclass[]) RETURNS boolean
        LANGUAGE sql AS 'SELECT true';
        CREATE FUNCTION lake_replication.lock_target_claim(name) RETURNS void LANGUAGE sql AS 'SELECT';
        CREATE TABLE lake_replication.source_connections (subscription_id bigint PRIMARY KEY,source_user text);
        INSERT INTO lake_replication.source_connections VALUES (1,session_user);
        CREATE FUNCTION lake_replication.assert_native_worker(bigint,bigint) RETURNS void
        LANGUAGE plpgsql AS $$ BEGIN
            PERFORM FROM lake_replication.native_registration
            WHERE subscription_id=$1 AND generation=$2 AND running AND worker_oid=session_user::regrole::oid
            FOR SHARE;
            IF NOT FOUND THEN RAISE EXCEPTION 'obsolete worker' USING ERRCODE='42501'; END IF;
        END $$;
        CREATE FUNCTION lake_replication.native_publication_tables(oid,name) RETURNS oid[]
        LANGUAGE sql AS $$
            SELECT ARRAY(SELECT prrelid FROM pg_publication_rel WHERE prpubid=$1 ORDER BY prrelid)
            FROM pg_publication WHERE oid=$1 AND pubname=$2
        $$;
        CREATE FUNCTION lake_replication.native_receipt(bigint) RETURNS SETOF bigint
            LANGUAGE sql AS 'SELECT 1::bigint WHERE false';
        CREATE TABLE public.native_copy_fixture (id bigint PRIMARY KEY,note text NOT NULL DEFAULT 'original');
        CREATE PUBLICATION native_copy_fixture_pub FOR TABLE public.native_copy_fixture;
        INSERT INTO lake_replication.native_registration
            SELECT 1,'ready',(SELECT oid FROM pg_database WHERE datname=current_database()),
                session_user::regrole::oid,oid,pubname,ARRAY['public.native_copy_fixture'::regclass::oid],
                'native_copy_retained',1,true,'native_copy_target','native_copy_target'::regnamespace,
                'lake_direct_1'::regnamespace,(pg_control_system()).system_identifier,
                (pg_control_checkpoint()).timeline_id
            FROM pg_publication WHERE pubname='native_copy_fixture_pub';
    '''
    snapshot_sql = (ROOT / 'extensions/lake_replication/native-snapshot.sql').read_text()
    # Deterministic filesystem samples with the installed policy functions.
    filesystem = (ROOT / 'extensions/lake_replication/native-filesystem.sql').read_text()
    begin = filesystem.index(" AS 'MODULE_PATHNAME'")
    end = filesystem.index('REVOKE ALL ON FUNCTION', begin)
    filesystem = filesystem[:begin] + """
        LANGUAGE sql VOLATILE AS 'SELECT 1073741824::bigint,1073741824::bigint,false';
    """ + filesystem[end:]
    subprocess.run(psql, input='\n'.join((setup, snapshot_sql, filesystem, 'COMMIT;', '')), check=True, text=True)
    exercise_staging_contention(psql)
    exercise_keeper_source_limit(psql, replication)
    exercise_source_shapes(psql)
    exercise_readback(psql)
    exercise_activation_recovery(psql)

    guard = Session(psql)
    operator = Session(psql)
    copy = Session(psql)
    owner = Session(replication)
    try:
        guard_pid, = guard.query('SELECT pg_backend_pid()')
        copy_pid, = copy.query('SELECT pg_backend_pid()')
        owner_pid, = owner.query('SELECT pg_backend_pid()')
        lock = 'BEGIN READ ONLY; LOCK TABLE public.native_copy_fixture IN ACCESS SHARE MODE'
        guard.query(lock)
        def reserve(pid):
            return f'''SELECT exporter_slot FROM lake_replication.reserve_native_snapshot(1,1,{int(guard_pid)},
                ARRAY['public.native_copy_fixture'::regclass::oid],{int(pid)})'''

        assert copy.query(f'''DO $$ BEGIN
            PERFORM * FROM lake_replication.reserve_native_snapshot(1,1,{int(guard_pid)},
                ARRAY['public.native_copy_fixture'::regclass::oid],{int(copy_pid)});
            RAISE EXCEPTION 'a non-replication exporter was accepted';
        EXCEPTION WHEN object_not_in_prerequisite_state THEN
            IF SQLERRM <> 'native snapshot exporter does not match its source connection' THEN RAISE; END IF;
        END $$''') == []
        temporary, = copy.query(reserve(owner_pid))
        position, snapshot = export_snapshot(owner, temporary)
        assert operator.query(f'''DO $$ BEGIN
            PERFORM lake_replication.assert_native_snapshot_reservation(1,1,'{position}');
            RAISE EXCEPTION 'a different copy backend was accepted';
        EXCEPTION WHEN insufficient_privilege THEN NULL;
        END $$''') == []
        check_guard = f"SELECT lake_replication.assert_native_snapshot_reservation(1,1,'{position}')"
        attempt, = copy.query(check_guard)
        copy.query(import_sql(snapshot))
        assert copy.query(check_guard) == [attempt]
        assert copy.query('''DO $$ BEGIN
            PERFORM lake_replication.assert_native_snapshot_reservation(1,1,'0/0');
            RAISE EXCEPTION 'a different export position was accepted';
        EXCEPTION WHEN object_not_in_prerequisite_state THEN
            IF SQLERRM <> 'native snapshot exporter or export boundary was lost' THEN RAISE; END IF;
        END $$''') == []
        guard.query('COMMIT')
        guard.query(lock)
        assert copy.query(f'''DO $$ BEGIN
            PERFORM lake_replication.assert_native_snapshot_reservation(1,1,'{position}');
            RAISE EXCEPTION 'a replacement source guard was accepted';
        EXCEPTION WHEN object_not_in_prerequisite_state THEN
            IF SQLERRM <> 'native snapshot source guard transaction was lost' THEN RAISE; END IF;
        END $$''') == []
        copy.query('ROLLBACK')
        assert operator.query(f'''SELECT count(*) FROM lake_replication.native_snapshot_status
            WHERE backend_pid={int(copy_pid)} AND attempt_id={int(attempt)}''') == ['1']
        copy.close()
        copy = None
        assert operator.query(f'''SELECT count(*) FROM lake_replication.native_snapshot_status
            WHERE attempt_id={int(attempt)}''') == ['0']
        retry = Session(psql)
        retry_owner = Session(replication)
        try:
            retry_pid, = retry_owner.query('SELECT pg_backend_pid()')
            retry_slot, = retry.query(reserve(retry_pid))
            retry_position, retry_snapshot = export_snapshot(retry_owner, retry_slot)
            retry.query(import_sql(retry_snapshot))
            new_attempt, = retry.query(
                f"SELECT lake_replication.assert_native_snapshot_reservation(1,1,'{retry_position}')")
            assert int(new_attempt) > int(attempt)
            assert operator.query(f'''SELECT count(*) FROM lake_replication.native_snapshot_reservations
                WHERE attempt_id={int(attempt)}''') == ['0']
            assert operator.query(f'SELECT pg_terminate_backend({int(retry_pid)},5000)') == ['t']
            assert retry.query(f'''DO $$ BEGIN
                PERFORM lake_replication.assert_native_snapshot_reservation(1,1,'{retry_position}');
                RAISE EXCEPTION 'a lost exporter was accepted';
            EXCEPTION WHEN object_not_in_prerequisite_state THEN
                IF SQLERRM <> 'native snapshot exporter or export boundary was lost' THEN RAISE; END IF;
            END $$''') == []
        finally:
            retry.close()
            retry_owner.close()
    finally:
        if copy is not None:
            copy.close()
        guard.close()
        operator.close()
        owner.close()

    exercise_shared_limits(psql, replication)
    for fault in ('exporter', 'guard', 'generation'):
        exercise_keeper(psql, replication, fault)


def exercise_keeper_source_limit(psql, replication):
    with ExitStack() as sessions:
        control, guard, exporter = Session(psql), Session(psql), Session(replication)
        for session in (control, guard, exporter):
            sessions.callback(session.close)

        extra_sources = [f'native_copy_limit.source_{index}' for index in range(1, 33)]
        control.query('CREATE SCHEMA native_copy_limit; ' + '; '.join(
            f'CREATE TABLE {table} (id bigint PRIMARY KEY)' for table in extra_sources))
        control.query("SELECT pg_create_logical_replication_slot('native_copy_retained','pgoutput')")
        slot_state = '''SELECT slot_name,restart_lsn,confirmed_flush_lsn,active,temporary
            FROM pg_replication_slots WHERE database=current_database() ORDER BY slot_name'''
        before = control.query(slot_state)
        refresh_sources = '''UPDATE lake_replication.native_registration SET source_tables=
            lake_replication.native_publication_tables(publication_oid,publication) RETURNING source_tables'''
        guard_pid, = guard.query('SELECT pg_backend_pid()')
        exporter_pid, = exporter.query('SELECT pg_backend_pid()')

        def admit(tables):
            names = ','.join(tables)
            control.query(f'ALTER PUBLICATION native_copy_fixture_pub SET TABLE {names}')
            sources, = control.query(refresh_sources)
            guard.query(f'BEGIN READ ONLY; LOCK TABLE {names} IN ACCESS SHARE MODE')
            return f"lake_replication.admit_native_snapshot_keepers(1,1,{guard_pid},'{sources}'::oid[],{exporter_pid})"

        overflow = admit([SOURCE, *extra_sources])
        control.query(f'''DO $$ BEGIN
            PERFORM {overflow};
            RAISE EXCEPTION 'keeper admitted 33 source tables';
        EXCEPTION WHEN object_not_in_prerequisite_state THEN
            IF SQLERRM <> 'native snapshot has an invalid source table count' THEN RAISE; END IF;
        END $$''')
        empty_progress = '''SELECT NOT EXISTS (SELECT FROM lake_replication.native_snapshot_reservations)
            AND NOT EXISTS (SELECT FROM lake_replication.native_snapshot_copy_progress)
            AND NOT EXISTS (SELECT FROM lake_replication.native_snapshot_chunk_receipts)
            AND NOT EXISTS (SELECT FROM pg_class WHERE relnamespace='lake_replication'::regnamespace
                AND starts_with(relname,'native_snapshot_stage_'))'''
        assert control.query(empty_progress) == ['t']
        assert control.query('SELECT count(*) FROM lake_replication.native_snapshot_keepers') == ['0']
        assert control.query(slot_state) == before
        guard.query('ROLLBACK')

        at_limit = admit([SOURCE, *extra_sources[:-1]])
        attempt, slot = control.query(f'SELECT * FROM {at_limit}')[0].split('|')
        assert control.query(f'''SELECT count(*), array_agg(p.source_relation ORDER BY p.source_relation)
                = (SELECT source_tables FROM lake_replication.native_registration WHERE subscription_id=1)
            FROM lake_replication.native_snapshot_copy_progress p
            JOIN pg_class c ON c.oid=p.stage_relation AND c.relname=p.stage_name
                AND c.relnamespace='lake_replication'::regnamespace AND c.relkind='r'
            WHERE p.attempt_id={attempt}''') == ['32|t']
        position, snapshot = export_snapshot(exporter, slot)
        assert control.query(f"SELECT lake_replication.check_native_snapshot_keeper(1,1,{attempt},"
                             f"'{snapshot}','{position}')") == ['t']
        guard.close()
        exporter.close()
        wait_for_keeper_exit(control, guard_pid, exporter_pid)
        assert control.query(f'SELECT lake_replication.reconcile_native_snapshot_keeper(1,{attempt})') == ['t']
        assert control.query(empty_progress) == ['t']
        assert control.query(slot_state) == before
        control.query('''ALTER PUBLICATION native_copy_fixture_pub SET TABLE public.native_copy_fixture;
            DROP SCHEMA native_copy_limit CASCADE;
            SELECT pg_drop_replication_slot('native_copy_retained')''')
        control.query(refresh_sources)


def exercise_staging_contention(psql):
    # Independent progress rows isolate the shared byte accounting from
    # keeper/slot admission. The live two-table copier below tests real pages.
    with ExitStack() as stack:
        first, other = Session(psql), Session(psql)
        stack.callback(first.close)
        stack.callback(other.close)
        first.query("""
            INSERT INTO lake_replication.worker_launch_config(subscription_id) VALUES (2);
            INSERT INTO lake_replication.native_registration(subscription_id) VALUES (2);
            INSERT INTO lake_replication.native_snapshot_keepers
                (attempt_id,subscription_id,generation,slot_name)
                VALUES (-1,1,1,'stage_first'),(-2,2,1,'stage_second');
            INSERT INTO lake_replication.native_snapshot_copy_progress
                (attempt_id,source_relation,stage_relation,stage_name,key_column,source_definition,max_rows,max_encoded_bytes)
                VALUES (-1,1,1,'stage_first','id','{}',10,100),(-2,2,2,'stage_second','id','{}',10,100);
            SELECT lake_replication.set_native_staging_limit(100)
        """)
        usage = 'SELECT staged_bytes FROM lake_replication.native_staging_budget'
        spend = 'UPDATE lake_replication.native_snapshot_copy_progress SET staged_bytes=60 WHERE attempt_id=-2'
        first.query('BEGIN; UPDATE lake_replication.native_snapshot_copy_progress SET staged_bytes=60 WHERE attempt_id=-1')
        other.query("SET lock_timeout='100ms'")
        for error in ('55P03', '53000'):
            other.query(f"""DO $$ BEGIN
                {spend};
                RAISE EXCEPTION 'concurrent charge succeeded';
            EXCEPTION WHEN SQLSTATE '{error}' THEN NULL; END $$""")
            if error == '55P03':
                first.query('COMMIT')
        assert other.query(usage) == ['60']
        assert other.query('SELECT staged_bytes FROM lake_replication.native_snapshot_copy_progress WHERE attempt_id=-2') == ['0']
        first.query('DELETE FROM lake_replication.native_snapshot_keepers WHERE attempt_id=-1')
        assert other.query(usage) == ['0']
        other.query(spend)
        assert first.query(usage) == ['60']
        first.query("""DELETE FROM lake_replication.native_snapshot_keepers WHERE attempt_id=-2;
            DELETE FROM lake_replication.native_registration WHERE subscription_id=2;
            DELETE FROM lake_replication.worker_launch_config WHERE subscription_id=2;
            SELECT lake_replication.set_native_staging_limit(NULL)""")
        assert first.query(usage) == ['0']


def wait_for_keeper_exit(control, guard_pid, exporter_pid):
    # psql can exit before the server retires the corresponding backends.
    # Reconciliation must still refuse a live guard or exporter.
    deadline = time.monotonic() + 10
    while control.query(f'''SELECT EXISTS (SELECT FROM pg_stat_activity
        WHERE pid IN ({guard_pid},{exporter_pid}))''') != ['f']:
        if time.monotonic() >= deadline:
            raise AssertionError('keeper backends still active after client disconnect')
        time.sleep(0.05)


def exercise_shared_limits(psql, replication):
    with ExitStack() as sessions:
        def connect(args):
            session = Session(args)
            sessions.callback(session.close)
            return session

        control, guard, copier, owner = connect(psql), connect(psql), connect(psql), connect(replication)
        control.query('''CREATE TABLE native_copy_second (id bigint PRIMARY KEY,note text);
            ALTER PUBLICATION native_copy_fixture_pub ADD TABLE native_copy_second;
            UPDATE lake_replication.native_registration SET source_tables=
                lake_replication.native_publication_tables(publication_oid,publication);
            SELECT pg_create_logical_replication_slot('native_copy_retained','pgoutput')''')
        first, second = control.query(f"SELECT '{SOURCE}'::regclass::oid; SELECT 'native_copy_second'::regclass::oid")
        guard_pid, = guard.query(f'BEGIN READ ONLY; LOCK TABLE {SOURCE},native_copy_second IN ACCESS SHARE MODE; '
                                 'SELECT pg_backend_pid()')
        owner_pid, = owner.query('SELECT pg_backend_pid()')
        admit = f'lake_replication.admit_native_snapshot_keepers(1,1,{guard_pid},'
        for invalid in [first, f'{second},{first}', f'{first},{first}']:
            refuse(control, f'{admit}ARRAY[{invalid}]::oid[],{owner_pid},2,64)', '55000')
        attempt, slot = control.query(f'SELECT * FROM {admit}ARRAY[{first},{second}]::oid[],{owner_pid},2,64)')[0].split('|')
        position, snapshot = export_snapshot(owner, slot)
        assert control.query(f"SELECT lake_replication.check_native_snapshot_keeper(1,1,{attempt},"
                             f"'{snapshot}','{position}')") == ['t']
        pid, started = copier.query('SELECT pid,backend_start FROM pg_stat_activity WHERE pid=pg_backend_pid()')[0].split('|')
        assert control.query(f"SELECT lake_replication.attach_native_snapshot_copier(1,1,{attempt},0,"
                             f"{pid},'{started}')") == ['1']

        def page(source, rows):
            payload = sql_literal(json.dumps(rows))
            return f'lake_replication.stage_native_snapshot_chunk(1,1,{attempt},1,{source},0,NULL,{payload},true)'

        one = [dict(id=1, note='a')]
        budget = 'SELECT staged_bytes FROM lake_replication.native_staging_budget'
        limit = 'lake_replication.set_native_staging_limit'
        size = int(control.query(f"SELECT octet_length({sql_literal(json.dumps(one))}::jsonb::text)")[0])
        refuse(control, f'{limit}(-1)', '22023')
        control.query(f'SELECT {limit}(0)')
        refuse(copier, page(first, one), '53000')
        assert control.query(budget) == ['0']
        control.query(f'SELECT {limit}({size})')
        copier.query('BEGIN')
        assert copier.query('SELECT ' + page(first, one)) == ['t']
        assert copier.query(budget) == [str(size)] and control.query(budget) == ['0']
        control.query("SET lock_timeout='100ms'")
        refuse(control, f'{limit}(0)', '55P03')
        control.query('RESET lock_timeout')
        copier.query('ROLLBACK')
        assert control.query(budget) == ['0']
        assert copier.query('SELECT ' + page(first, one)) == ['t']
        refuse(control, f'{limit}({size-1})', '53000')
        refuse(copier, page(second, one), '53000')
        assert control.query(budget) == [str(size)]
        assert control.query(f'''SELECT staged_rows,next_chunk FROM lake_replication.native_snapshot_copy_progress
            WHERE attempt_id={attempt} AND source_relation={second}''') == ['0|0']
        control.query(f'SELECT {limit}({2*size})')
        # Both submissions fit a single heap in isolation.
        refuse(copier, page(second, one + [dict(id=2, note='b')]), '53000')
        refuse(copier, page(second, [dict(id=1, note='x' * 24)]), '53000')
        assert copier.query('SELECT ' + page(second, one)) == ['t']
        guard.close()
        owner.close()
        wait_for_keeper_exit(control, guard_pid, owner_pid)
        stages = [f'lake_replication.native_snapshot_stage_{attempt}_{oid}' for oid in (first, second)]
        copier.query(f'BEGIN; LOCK TABLE {stages[1]} IN ACCESS SHARE MODE')
        cleanup = f'lake_replication.reconcile_native_snapshot_keeper(1,{attempt})'
        refuse(control, cleanup, '55P03')
        assert control.query(budget) == [str(2*size)]
        assert control.query(f'SELECT count(*) FROM {stages[0]}; SELECT count(*) FROM {stages[1]}') == ['1', '1']
        copier.query('ROLLBACK')
        assert control.query(f'SELECT {cleanup}') == ['t']
        assert control.query(budget) == ['0']
        control.query(f'SELECT {limit}(NULL)')
        assert control.query(f"SELECT to_regclass('{stages[0]}') IS NULL AND to_regclass('{stages[1]}') IS NULL") == ['t']
        control.query('''SELECT pg_drop_replication_slot('native_copy_retained');
            DROP TABLE native_copy_second;
            UPDATE lake_replication.native_registration SET source_tables=
                lake_replication.native_publication_tables(publication_oid,publication)''')


def refuse(connection, statement, sqlstate):
    connection.query(f'''DO $$ BEGIN
        PERFORM {statement};
        RAISE EXCEPTION 'unexpected authorization';
    EXCEPTION WHEN SQLSTATE '{sqlstate}' THEN NULL;
    END $$''')


def exercise_source_shapes(psql):
    session = Session(psql)
    try:
        session.query("BEGIN; CREATE DOMAIN public.snapshot_counter AS integer")
        for key in ('smallint', 'integer', 'bigint'):
            session.query(f"""CREATE TABLE public.snapshot_{key} (
                id {key} PRIMARY KEY, flag boolean, s smallint, i integer, b bigint, t text)""")
            assert session.query(f"""SELECT key_column FROM lake_replication.native_snapshot_source_definition(
                'public.snapshot_{key}'::regclass)""") == ['id']
        for columns in (
            'id integer UNIQUE',
            'id boolean PRIMARY KEY',
            'id text PRIMARY KEY',
            'id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY',
            'id integer PRIMARY KEY, v snapshot_counter',
            'id integer PRIMARY KEY, v double precision',
            'id integer PRIMARY KEY, v text COLLATE "C"',
            'id integer PRIMARY KEY, v integer GENERATED ALWAYS AS (id+1) STORED',
            'id integer, v smallint, PRIMARY KEY(id,v)',
        ):
            session.query(f'SAVEPOINT shape; CREATE TABLE public.snapshot_invalid ({columns})')
            assert session.query("""SELECT count(*) FROM lake_replication.native_snapshot_source_definition(
                'public.snapshot_invalid'::regclass)""") == ['0'], columns
            session.query('ROLLBACK TO shape; RELEASE shape')
        session.query('ROLLBACK')
    finally:
        session.close()


def exercise_readback(psql):
    # Compare the actual activation predicate with an independent multiset
    # comparison, including equal counts with one key replaced by a duplicate.
    session = Session(psql)
    try:
        session.query('BEGIN')
        session.query("""CREATE TEMP TABLE stage ("Key id" bigint PRIMARY KEY, note text, t text);
            CREATE TEMP TABLE target (LIKE stage);
            ALTER TABLE target ALTER COLUMN "Key id" DROP NOT NULL""")
        check = """SELECT lake_replication.native_snapshot_rows_match('stage','target','Key id'),
            NOT EXISTS ((TABLE stage EXCEPT ALL TABLE target) UNION ALL (TABLE target EXCEPT ALL TABLE stage))"""
        assert session.query(check) == ['t|t']
        session.query("""INSERT INTO stage VALUES (-9223372036854775808,NULL,'α'),
            (0,'',''),(9223372036854775807,'café',NULL);
            INSERT INTO target SELECT * FROM stage ORDER BY "Key id" DESC""")
        assert session.query(check) == ['t|t']
        for mutation in [
            'DELETE FROM target WHERE "Key id"=0',
            'INSERT INTO target SELECT * FROM stage LIMIT 1',
            'UPDATE target SET "Key id"=NULL WHERE "Key id"=0',
            'UPDATE target SET "Key id"=1 WHERE "Key id"=0',
            'UPDATE target SET "Key id"=0 WHERE "Key id">0',
            """DELETE FROM target WHERE "Key id"=0;
               INSERT INTO target SELECT * FROM stage WHERE "Key id">0""",
            "UPDATE target SET note='' WHERE note IS NULL",
            "UPDATE target SET note='café' WHERE note='café'",
        ]:
            session.query('SAVEPOINT original; ' + mutation)
            assert session.query(check) == ['f|f'], mutation
            session.query('ROLLBACK TO original; RELEASE original')
        session.query('ROLLBACK')
    finally:
        session.close()


def exercise_activation_recovery(psql):
    # The installed fixture exercises pg_lake writes. This fixture seeds the
    # committed activation state so it can perturb recovery independently.
    with ExitStack() as sessions:
        controller = Session(psql)
        sessions.callback(controller.close)
        source = f"'{SOURCE}'::regclass"
        mirror = f"native_copy_target.{SOURCE.split('.')[1]}"
        attempt = 900000
        verify = f'lake_replication.verify_native_snapshot_activation(1,1,{attempt},{source})'
        refuse(controller, verify, '55000')
        controller.query(f'''CREATE FOREIGN DATA WRAPPER native_recovery_fixture;
            CREATE SERVER native_recovery_fixture FOREIGN DATA WRAPPER native_recovery_fixture;
            CREATE FOREIGN TABLE {mirror} (id bigint,note text) SERVER native_recovery_fixture;
            SELECT pg_create_logical_replication_slot('native_copy_retained','pgoutput')''')
        floor, = controller.query('SELECT pg_current_wal_flush_lsn()')
        destination, = controller.query(f"SELECT '{mirror}'::regclass::oid")
        controller.query(f'''BEGIN;
            INSERT INTO lake_replication.native_snapshot_keepers
                (attempt_id,subscription_id,generation,slot_name,snapshot_name,consistent_lsn,
                 exporter_virtual_transaction,activated,released_at)
            VALUES ({attempt},1,1,'native_copy_retained','fixture','{floor}','1/1',true,clock_timestamp());
            INSERT INTO lake_replication.native_snapshot_activations
            SELECT {attempt},subscription_id,generation,system_identifier,database_oid,timeline,slot_name,
                {source},{mirror.split('.')[0]!r}::regnamespace,{destination},'{floor}','{floor}',0,2
            FROM lake_replication.native_registration WHERE subscription_id=1;
            INSERT INTO lake_replication.native_target_identity VALUES (1,{destination});
            INSERT INTO lake_direct_1.stream
            SELECT 1,slot_name,publication,system_identifier::text,database_oid,timeline,'{floor}','{floor}',0,0,NULL
            FROM lake_replication.native_registration WHERE subscription_id=1;
            INSERT INTO lake_direct_1.mapping VALUES
                ({source},{destination},to_jsonb({source}::oid),to_jsonb({source}::oid),to_jsonb({destination}::oid));
            INSERT INTO lake_direct_1.snapshot_state VALUES (1,'fixture','{floor}',0,2,1);
            INSERT INTO lake_direct_1.snapshot_tables VALUES ({source},0,2);
            COMMIT''')
        contender = Session(psql)
        sessions.callback(contender.close)
        # Hold verification open through dispatch. Competing DDL and a
        # lifecycle change must fail promptly, while ordinary writes remain possible.
        controller.query('BEGIN')
        assert controller.query(f'SELECT {verify}') == [destination]
        contender.query(f"""DO $$ BEGIN
            LOCK TABLE {SOURCE} IN ACCESS EXCLUSIVE MODE NOWAIT;
            RAISE EXCEPTION 'source DDL lock was available';
        EXCEPTION WHEN lock_not_available THEN NULL; END $$""")
        contender.query("""DO $$ BEGIN
            PERFORM FROM lake_replication.service_status WHERE subscription_id=1 FOR UPDATE NOWAIT;
            RAISE EXCEPTION 'service row was available';
        EXCEPTION WHEN lock_not_available THEN NULL; END $$""")
        contender.query(f"BEGIN; LOCK TABLE {SOURCE} IN ROW EXCLUSIVE MODE NOWAIT; ROLLBACK")
        controller.query('COMMIT')
        contender.query(f'BEGIN; LOCK TABLE {SOURCE} IN ACCESS EXCLUSIVE MODE NOWAIT; ROLLBACK')
        assert controller.query(f'SELECT {verify}') == [destination]
        refuse(controller, f'lake_replication.verify_native_snapshot_activation(1,2,{attempt},{source})', '55000')
        refuse(controller, f'lake_replication.verify_native_snapshot_activation(1,1,{attempt},0)', '55000')
        for mutation in (
            f'UPDATE lake_replication.native_snapshot_keepers SET released_at=NULL WHERE attempt_id={attempt}',
            f'UPDATE lake_replication.native_snapshot_activations SET copied_rows=1 WHERE attempt_id={attempt}',
            'DELETE FROM lake_replication.native_target_identity',
            'DELETE FROM lake_replication.native_publication_fence',
            f'ALTER FOREIGN TABLE {mirror} RENAME TO stale_mirror_name',
            "UPDATE lake_direct_1.mapping SET destination_shape='null'",
            'UPDATE lake_direct_1.stream SET replay_lsn=replay_lsn+1::numeric',
            'UPDATE lake_replication.native_registration SET running=false',
        ):
            controller.query(f'BEGIN; {mutation}')
            refuse(controller, verify, '55000')
            controller.query('ROLLBACK')
        # Add a second target to the synthetic receipt and perturb only
        # that source. The first mapping and shared stream remain intact.
        second = "'native_copy_second'::regclass"
        target = "'native_copy_target.native_copy_second'::regclass"
        controller.query(f'''BEGIN;
            CREATE TABLE native_copy_second (id bigint PRIMARY KEY,note text);
            ALTER PUBLICATION native_copy_fixture_pub ADD TABLE native_copy_second;
            UPDATE lake_replication.native_registration SET source_tables=
                lake_replication.native_publication_tables(publication_oid,publication);
            CREATE FOREIGN TABLE native_copy_target.native_copy_second (id bigint,note text)
                SERVER native_recovery_fixture;
            INSERT INTO lake_replication.native_snapshot_activations
            SELECT attempt_id,subscription_id,generation,system_identifier,database_oid,timeline,slot_name,
                   {second},target_namespace,{target},published_lsn,replay_lsn,1,33
            FROM lake_replication.native_snapshot_activations;
            INSERT INTO lake_replication.native_target_identity VALUES (1,{target});
            INSERT INTO lake_direct_1.mapping VALUES
                ({second},{target},to_jsonb({second}::oid),to_jsonb({second}::oid),to_jsonb({target}::oid));
            INSERT INTO lake_direct_1.snapshot_tables VALUES ({second},1,33);
            UPDATE lake_direct_1.snapshot_state SET table_count=2,rows_copied=1,input_bytes=35''')
        assert controller.query(f'SELECT {verify}') == [destination]
        refuse(controller, f'lake_replication.verify_native_snapshot_activation(1,1,{attempt},{second})', '55000')
        for mutation in (
            f'DELETE FROM lake_replication.native_snapshot_activations WHERE source_relation={second}',
            f'DELETE FROM lake_replication.native_target_identity WHERE target_oid={target}',
            f'DELETE FROM lake_direct_1.mapping WHERE source_relation={second}',
            f'UPDATE lake_direct_1.mapping SET destination_relation={destination} WHERE source_relation={second}',
            f'UPDATE lake_direct_1.snapshot_tables SET input_bytes=34 WHERE source_relation={second}',
            'UPDATE lake_direct_1.snapshot_state SET table_count=1',
        ):
            controller.query(f'SAVEPOINT intact; {mutation}')
            refuse(controller, verify, '55000')
            controller.query('ROLLBACK TO intact; RELEASE intact')
        controller.query('ROLLBACK')
        controller.query('BEGIN ISOLATION LEVEL REPEATABLE READ')
        refuse(controller, verify, '25001')
        controller.query('ROLLBACK')
        controller.query('CHECKPOINT')
        controller.query("SELECT pg_replication_slot_advance('native_copy_retained',pg_current_wal_flush_lsn())")
        assert controller.query(f"""SELECT confirmed_flush_lsn>'{floor}'::pg_lsn FROM pg_replication_slots
            WHERE slot_name='native_copy_retained'""") == ['t']
        refuse(controller, verify, '55000')
        controller.query("SELECT pg_drop_replication_slot('native_copy_retained')")
        refuse(controller, verify, '55000')
        controller.query(f'''BEGIN;
            DELETE FROM lake_replication.native_snapshot_keepers WHERE attempt_id={attempt};
            DELETE FROM lake_replication.native_target_identity;
            TRUNCATE lake_direct_1.stream,lake_direct_1.mapping,lake_direct_1.snapshot_state,lake_direct_1.snapshot_tables;
            DROP FOREIGN TABLE {mirror};
            DROP SERVER native_recovery_fixture;
            DROP FOREIGN DATA WRAPPER native_recovery_fixture;
            COMMIT''')


def verifier_progress(attempt):
    return f"lake_replication.native_snapshot_verifier_progress(1,1,{attempt},'{SOURCE}'::regclass)"


def exercise_activation_rejections(controller, attempt, verified):
    activate = f"lake_replication.activate_native_snapshot(1,1,{attempt},'{SOURCE}'::regclass)"
    refuse(controller, f"lake_replication.activate_native_snapshot(1,2,{attempt},'{SOURCE}'::regclass)", '42501')
    controller.query('BEGIN ISOLATION LEVEL REPEATABLE READ')
    refuse(controller, activate, '25001')
    controller.query('ROLLBACK')
    controller.query("BEGIN; SET LOCAL synchronous_commit=off")
    refuse(controller, activate, '25001')
    controller.query('ROLLBACK')
    if verified:
        # Simulate progress from a controller with looser admission limits.
        for field, maximum, over in [('rows', 'max_rows', 250001), ('bytes', 'max_encoded_bytes', 134217729)]:
            controller.query(f'''BEGIN; UPDATE lake_replication.native_snapshot_copy_progress
                SET {maximum}={over}, staged_{field}={over}, verified_{field}={over}
                WHERE attempt_id={attempt}''')
            refuse(controller, activate, '53000')
            controller.query('ROLLBACK')
        controller.query('BEGIN')
        controller.query(f'''UPDATE lake_replication.native_snapshot_copy_progress
            SET source_definition='[]' WHERE attempt_id={attempt}''')
        refuse(controller, activate, '55000')
        controller.query('ROLLBACK')
        controller.query(f'BEGIN; CREATE TABLE native_copy_target.{SOURCE.split(".")[1]} (id bigint)')
        refuse(controller, activate, '55000')
        controller.query('ROLLBACK')
        if controller.query("SELECT EXISTS(SELECT FROM pg_extension WHERE extname='pg_lake_table')") == ['f']:
            refuse(controller, activate, '0A000')
    else:
        refuse(controller, activate, '55000')
    assert controller.query(f'''SELECT
        NOT EXISTS (SELECT FROM lake_replication.native_snapshot_activations),
        NOT EXISTS (SELECT FROM lake_direct_1.stream),
        NOT EXISTS (SELECT FROM lake_replication.native_target_identity),
        released_at IS NULL AND NOT activated
        FROM lake_replication.native_snapshot_keepers WHERE attempt_id={attempt}''') == ['t|t|t|t']


def exercise_attachments(psql, controller, attempt, guard_pid, snapshot):
    outsider_role = 'native_snapshot_outsider_' + uuid.uuid4().hex[:12]
    controller.query(f'''CREATE ROLE {outsider_role} LOGIN;
        GRANT USAGE ON SCHEMA lake_replication TO {outsider_role}''')

    def backend(connection):
        pid, started_at = connection.query('''SELECT pid,backend_start FROM pg_stat_activity
            WHERE pid=pg_backend_pid()''')[0].split('|')
        return int(pid), started_at

    def attach(previous, pid, started_at):
        return f'''lake_replication.attach_native_snapshot_copier(1,1,{attempt},
            {previous},{pid},'{started_at}')'''

    def assert_copier(epoch, *, generation=1, attempt_id=attempt):
        return f'lake_replication.assert_native_snapshot_copier(1,{generation},{attempt_id},{epoch})'

    def arguments(epoch, source=f"'{SOURCE}'::regclass"):
        return f'1,1,{attempt},{epoch},{source}'

    def progress(epoch, source=f"'{SOURCE}'::regclass"):
        return f'lake_replication.native_snapshot_copier_progress({arguments(epoch, source)})'

    def boundary(connection, epoch):
        row, = connection.query(f'SELECT to_jsonb(p) FROM {progress(epoch)} p')
        return json.loads(row)

    def receipt(connection, epoch, chunk):
        rows = connection.query(f'''SELECT jsonb_build_array(after_key,last_key,row_count,
            terminal,copier_epoch,encoded_bytes)
            FROM lake_replication.native_snapshot_chunk_receipt({arguments(epoch)},{chunk})''')
        return json.loads(rows[0]) if rows else None

    def stage(epoch, chunk, after, rows, terminal=False):
        payload = sql_literal(json.dumps(rows))
        return f'''lake_replication.stage_native_snapshot_chunk({arguments(epoch)},
            {chunk},{sql_key(after)},{payload}::jsonb,{str(terminal).lower()})'''

    try:
        with ExitStack() as stack:
            first = Session(psql)
            stack.callback(first.close)
            second = Session(psql)
            stack.callback(second.close)
            outsider = Session([*psql[:-1], psql[-1] + f' user={outsider_role}'])
            stack.callback(outsider.close)
            refuse(outsider, 'lake_replication.set_native_keeper_wal_limit(0)', '42501')
            refuse(outsider, "lake_replication.assert_native_keeper_headroom('native_copy_retained')", '42501')

            first_pid, first_start = backend(first)
            second_pid, second_start = backend(second)
            outsider_pid, outsider_start = backend(outsider)
            guard_start, = controller.query(f'SELECT backend_start FROM pg_stat_activity WHERE pid={guard_pid}')
            refuse(controller, attach(0, outsider_pid, outsider_start), '42501')
            refuse(controller, attach(0, guard_pid, guard_start), '42501')
            refuse(controller, attach(0, first_pid, '2000-01-01 00:00:00+00'), '42501')
            refuse(outsider, attach(0, first_pid, first_start), '42501')
            refuse(outsider, assert_copier(1), '42501')
            refuse(outsider, progress(1), '42501')
            refuse(outsider, verifier_progress(attempt), '42501')
            assert controller.query(f'SELECT {attach(0, first_pid, first_start)}') == ['1']

            refuse(second, assert_copier(1), '42501')
            refuse(second, progress(1), '42501')
            refuse(first, assert_copier(1, attempt_id=0), '42501')
            refuse(first, assert_copier(1, generation=2), '42501')
            refuse(first, assert_copier('NULL'), '42501')
            refuse(first, progress(1, '0::oid'), '55000')
            first.query(import_sql(snapshot))
            refuse(first, progress(1), '25001')
            first.query('ROLLBACK')

            initial = boundary(first, 1)
            refuse(controller, verifier_progress(attempt), '55000')
            assert (initial['next_chunk'], initial['after_key'], initial['complete'],
                    initial['snapshot_name'], initial['key_column']) == (0, None, False, snapshot, 'id')
            stage_relation = 'lake_replication.' + initial['stage_name']
            refuse(outsider, f'(SELECT count(*) FROM {stage_relation})', '42501')

            # A replacement relation at the same name cannot inherit progress.
            renamed = initial['stage_name'] + '_original'
            controller.query(f'ALTER TABLE {stage_relation} RENAME TO {renamed}; '
                             f'CREATE TABLE {stage_relation} (id bigint)')
            refuse(first, progress(1), '55000')
            controller.query(f'DROP TABLE {stage_relation}; '
                             f'ALTER TABLE lake_replication.{renamed} RENAME TO {initial["stage_name"]}')

            first_reader = Session(psql)
            stack.callback(first_reader.close)
            first_reader.query(import_sql(initial['snapshot_name']))
            rows = read_chunk(first_reader, SOURCE, None)
            assert rows == [{'id': key, 'note': 'original'} for key in KEYS[:2]]
            first_reader.query('ROLLBACK')
            first_page = stage(1, 0, None, rows)
            # Refusals must not consume the first receipt or the attachment.
            first.query('''BEGIN;
                CREATE OR REPLACE FUNCTION lake_replication.sample_native_filesystems(
                    OUT data_free_bytes bigint, OUT wal_free_bytes bigint, OUT shared_filesystem boolean
                ) RETURNS record LANGUAGE sql VOLATILE AS 'SELECT NULL::bigint,100::bigint,false';
                SELECT lake_replication.set_native_filesystem_limits(0,NULL)''')
            refuse(first, first_page, '53000')
            first.query('ROLLBACK')
            for data, wal in [(1073741824, 0), (0, 1073741825)]:
                controller.query(f'SELECT lake_replication.set_native_filesystem_limits({data},{wal})')
                refuse(first, first_page, '53000')
            controller.query('SELECT lake_replication.set_native_filesystem_limits(NULL,NULL)')
            controller.query('SELECT lake_replication.set_native_keeper_wal_limit(0)')
            refuse(first, first_page, '53000')
            controller.query('SELECT lake_replication.set_native_keeper_wal_limit(NULL)')
            assert boundary(first, 1) == initial
            assert controller.query(f'SELECT count(*) FROM {stage_relation}') == ['0']
            refuse(first, stage(1, 0, None, rows[::-1]), '22023')
            refuse(first, stage(1, 0, None, [{'id': KEYS[0]}]), '22023')
            refuse(first, stage(1, 0, None, []), '22023')
            refuse(first, stage(1, 0, None, [{'id': key, 'note': ''} for key in range(1025)]), '22023')
            oversized = f'''lake_replication.stage_native_snapshot_chunk({arguments(1)},0,NULL,
                jsonb_build_array(jsonb_build_object('id',1,'note',repeat('x',1048576))),false)'''
            refuse(first, oversized, '22023')

            first.query('BEGIN')
            assert first.query(f'SELECT {first_page}') == ['t']
            assert controller.query(f'SELECT count(*) FROM {stage_relation}') == ['0']
            controller.query("SET lock_timeout='100ms'")
            refuse(controller, attach(1, second_pid, second_start), '55P03')
            controller.query('RESET lock_timeout')
            first.query('ROLLBACK')
            assert receipt(first, 1, 0) is None
            assert boundary(first, 1) == initial
            assert controller.query(f'SELECT count(*) FROM {stage_relation}') == ['0']

            # Discard the result and reconcile on the next attached backend.
            first.query(f'\\o /dev/null\nBEGIN; SET LOCAL synchronous_commit=on; SELECT {first_page}; COMMIT;\n'
                        '\\o\nSELECT 1')

            controller.query('BEGIN')
            assert controller.query(f'SELECT {attach(1, second_pid, second_start)}') == ['2']
            controller.query('ROLLBACK')
            assert first.query(f'SELECT {assert_copier(1)}') == ['t']
            refuse(second, assert_copier(2), '42501')
            assert controller.query(f'SELECT {attach(1, second_pid, second_start)}') == ['2']
            refuse(controller, attach(1, first_pid, first_start), '55000')
            refuse(first, assert_copier(1), '42501')
            refuse(first, assert_copier(2), '42501')
            refuse(first, first_page, '42501')
            assert second.query(f'SELECT {assert_copier(2)}') == ['t']
            attached = boundary(second, 2)
            assert (attached['stage_relation'], attached['next_chunk'], attached['after_key'],
                    attached['snapshot_name']) == (initial['stage_relation'], 1, KEYS[1], snapshot)
            assert receipt(second, 2, 0)[:5] == [None, KEYS[1], 2, False, 1]
            assert receipt(second, 2, 1) is None
            assert (attached['max_rows'], attached['max_encoded_bytes']) == (4, 512)
            assert (attached['staged_rows'], attached['staged_bytes']) == (2, receipt(second, 2, 0)[5])
            extra = [{'id': key, 'note': ''} for key in (KEYS[1]+1, KEYS[1]+2, KEYS[1]+3)]
            refuse(second, stage(2, 1, KEYS[1], extra), '53000')
            refuse(second, stage(2, 1, KEYS[1], [{'id': KEYS[2], 'note': 'x' * 450}]), '53000')
            assert boundary(second, 2) == attached and receipt(second, 2, 1) is None
            refuse(second, stage(2, 0, None, rows), '55000')
            refuse(second, stage(2, 1, None, rows), '55000')
            refuse(second, stage(2, 1, KEYS[1], rows), '22023')

            controller.query(f"UPDATE {SOURCE} SET note='changed'; INSERT INTO {SOURCE} VALUES (8,'new')")
            replacement_reader = Session(psql)
            stack.callback(replacement_reader.close)
            replacement_reader.query(import_sql(attached['snapshot_name']))
            remaining = read_chunk(replacement_reader, SOURCE, attached['after_key'])
            assert remaining == [{'id': key, 'note': 'original'} for key in KEYS[2:]]
            second.query('BEGIN')
            assert second.query(f'SELECT {stage(2, 1, KEYS[1], remaining)}') == ['t']
            assert controller.query(f'SELECT pg_terminate_backend({second_pid},5000)') == ['t']
            assert controller.query(f'SELECT attempt_id FROM lake_replication.native_snapshot_status') == [str(attempt)]
            refuse(controller, attach(2, second_pid, second_start), '42501')
            assert controller.query(f'SELECT {attach(2, first_pid, first_start)}') == ['3']
            assert first.query(f'SELECT {assert_copier(3)}') == ['t']
            assert receipt(first, 3, 1) is None
            assert boundary(first, 3) == attached
            replacement_reader.query('ROLLBACK')
            replacement_reader.query(import_sql(boundary(first, 3)['snapshot_name']))
            assert read_chunk(replacement_reader, SOURCE, KEYS[1]) == remaining
            assert first.query(f'SELECT {stage(3, 1, KEYS[1], remaining)}') == ['t']
            assert read_chunk(replacement_reader, SOURCE, KEYS[-1]) == []
            replacement_reader.query('ROLLBACK')
            assert first.query(f'SELECT {stage(3, 2, KEYS[-1], [], True)}') == ['t']
            assert receipt(first, 3, 2) == [KEYS[-1], None, 0, True, 3, 2]
            complete = boundary(first, 3)
            assert complete['staged_rows'] == 4
            assert complete['staged_bytes'] == sum(receipt(first, 3, n)[5] for n in range(3))
            assert (complete['next_chunk'], complete['after_key'], complete['complete']) == (3, KEYS[-1], True)
            refuse(first, stage(3, 3, KEYS[-1], [], True), '55000')
            assert controller.query(f'SELECT id,note FROM {stage_relation} ORDER BY id') == [
                f'{key}|original' for key in KEYS]
    finally:
        controller.query(f'''REVOKE USAGE ON SCHEMA lake_replication FROM {outsider_role};
            DROP ROLE {outsider_role}''')


def exercise_verification(psql, controller, attempt, stage_relation, snapshot, *, finish):
    progress = verifier_progress(attempt)
    receipts = 'lake_replication.native_snapshot_chunk_receipts'
    attempt_rows = f'attempt_id={attempt}'
    progress_rows = f'FROM lake_replication.native_snapshot_copy_progress WHERE {attempt_rows}'

    def boundary(connection):
        row, = connection.query(f'SELECT to_jsonb(v) FROM {progress} v')
        return json.loads(row)

    def verify(chunk, after, rows):
        payload = sql_literal(json.dumps(rows))
        return f'''lake_replication.verify_native_snapshot_chunk(1,1,{attempt},'{SOURCE}'::regclass,
            {chunk},{sql_key(after)},{payload}::jsonb)'''

    def page(reader, after, limit):
        predicate = '' if after is None else f'WHERE id>{sql_key(after)}'
        rows, = reader.query(f'''SELECT coalesce(jsonb_agg(to_jsonb(page) ORDER BY id),'[]'::jsonb)
            FROM (SELECT id,note FROM ONLY {SOURCE} {predicate} ORDER BY id LIMIT {limit}) page''')
        return json.loads(rows)

    with ExitStack() as sessions:
        reader = Session(psql)
        sessions.callback(reader.close)
        reader.query(import_sql(snapshot))
        boundaries = (None, KEYS[1], KEYS[-1])
        comparisons = [verify(chunk, after, page(reader, after, (2, 2, 1)[chunk]))
                       for chunk, after in enumerate(boundaries)]
        extra_source = verify(0, None, page(reader, None, 3))
        reader.query('ROLLBACK')
        assert page(reader, None, 2) != [{'id': key, 'note': 'original'} for key in KEYS[:2]]

        failures = (
            (f'DELETE FROM {stage_relation} WHERE id=4', 1),
            (f'UPDATE {stage_relation} SET id=5 WHERE id=4', 1),
            (f"UPDATE {stage_relation} SET note='wrong' WHERE id=4", 1),
            (f"INSERT INTO {stage_relation} VALUES (8,'extra')", 1),
            (f'DELETE FROM {receipts} WHERE {attempt_rows} AND chunk=1', 1),
            (f'UPDATE {receipts} SET after_key=-8 WHERE {attempt_rows} AND chunk=1', 1),
            (f'UPDATE {receipts} SET encoded_bytes=3 WHERE {attempt_rows} AND chunk=1', 1),
            (f'UPDATE {receipts} SET terminal=true WHERE {attempt_rows} AND chunk=1', 1),
            (f'INSERT INTO {receipts} VALUES ({attempt},\'{SOURCE}\'::regclass,3,0,NULL,0,2,true,3)', 2),
        )
        for mutation, failing_chunk in failures:
            controller.query('BEGIN')
            controller.query(mutation)
            for statement in comparisons[:failing_chunk]:
                assert controller.query(f'SELECT {statement}') == ['t']
            refuse(controller, comparisons[failing_chunk], '55000')
            controller.query('ROLLBACK')

        # A self-consistent early terminal receipt still needs both
        # independent lookaheads to prove that the stage and source end there.
        controller.query('BEGIN')
        controller.query(f'''DELETE FROM {receipts} WHERE {attempt_rows} AND chunk>0;
            UPDATE {receipts} SET terminal=true WHERE {attempt_rows} AND chunk=0;
            UPDATE lake_replication.native_snapshot_copy_progress p
            SET next_chunk=1,after_key=r.last_key,staged_rows=r.row_count,staged_bytes=r.encoded_bytes
            FROM {receipts} r WHERE p.attempt_id={attempt} AND r.attempt_id=p.attempt_id''')
        refuse(controller, comparisons[0], '55000')
        controller.query(f'DELETE FROM {stage_relation} WHERE id>{sql_key(KEYS[1])}')
        refuse(controller, extra_source, '55000')
        controller.query('ROLLBACK')

        assert controller.query(f'SELECT verification_stage_node IS NULL,verified_next_chunk {progress_rows}') == ['t|0']

        # Discard the verification response and resume from durable progress
        # with a new verifier and a new import of the original source snapshot.
        controller.query(f'\\o /dev/null\nBEGIN; SET LOCAL synchronous_commit=on; SELECT {comparisons[0]}; COMMIT;\n'
                         '\\o\nSELECT 1')
        fresh = Session(psql)
        sessions.callback(fresh.close)
        resume = boundary(fresh)
        assert (resume['next_chunk'], resume['after_key'], resume['row_count'], resume['terminal'],
                resume['verified'], resume['snapshot_name']) == (1, KEYS[1], 2, False, False, snapshot)
        refuse(fresh, comparisons[0], '55000')
        for write in (f"UPDATE {stage_relation} SET note='corrupt'", f'TRUNCATE {stage_relation}'):
            fresh.query(f'''DO $$ BEGIN
                {write};
                RAISE EXCEPTION 'sealed stage allowed writes';
            EXCEPTION WHEN object_not_in_prerequisite_state THEN NULL;
            END $$''')
        stage_name = resume['stage_name']
        fresh.query('BEGIN')
        fresh.query(f'ALTER TABLE {stage_relation} RENAME TO original_stage; '
                    f'CREATE TABLE {stage_relation} (LIKE lake_replication.original_stage)')
        refuse(fresh, progress, '55000')
        fresh.query('ROLLBACK')
        assert resume['stage_relation'] == boundary(fresh)['stage_relation']
        if not finish:
            return
        replacement = Session(psql)
        sessions.callback(replacement.close)
        replacement.query(import_sql(resume['snapshot_name']))
        while not resume['verified']:
            rows = page(replacement, resume['after_key'], resume['row_count'] + resume['terminal'])
            assert len(rows) == resume['row_count']
            call = verify(resume['next_chunk'], resume['after_key'], rows)
            assert fresh.query(f'SELECT {call}') == ['t']
            resume = boundary(fresh)
        assert resume['stage_name'] == stage_name
        assert (resume['next_chunk'], resume['after_key'], resume['terminal']) == (3, KEYS[-1], None)
        assert fresh.query(f'SELECT verified_rows,verified_bytes=staged_bytes,verified {progress_rows}') == ['4|t|t']
        refuse(fresh, comparisons[2], '55000')
        replacement.query('ROLLBACK')


def exercise_keeper(psql, replication, fault, restart=None):
    controller = Session(psql)
    guard = Session(psql)
    exporter = Session(replication)
    admission = Session(psql)
    reader = Session(psql)
    try:
        slot_state = """SELECT restart_lsn,confirmed_flush_lsn,active FROM pg_replication_slots
                         WHERE slot_name='native_copy_retained'"""
        stages_pages = fault in ('exporter', 'restart')
        keys = KEYS if stages_pages else (1,)
        controller.query(f'TRUNCATE {SOURCE}; INSERT INTO {SOURCE} (id) VALUES '
                         + ','.join(f'({sql_key(key)})' for key in keys))
        guard.query('BEGIN READ ONLY; LOCK TABLE public.native_copy_fixture IN ACCESS SHARE MODE')
        guard_pid, = guard.query('SELECT pg_backend_pid()')
        exporter_pid, = exporter.query('SELECT pg_backend_pid()')
        guard_pid, exporter_pid = int(guard_pid), int(exporter_pid)
        limits = ',4,512' if stages_pages else ''
        if fault == 'guard':
            for rows, size in [(250001, 134217728), (250000, 134217729)]:
                refuse(admission, f"lake_replication.admit_native_snapshot_keeper(1,1,{guard_pid},"
                                  f"'{SOURCE}'::regclass,{exporter_pid},{rows},{size})", '22023')
            limits = ',250000,134217728'
        admit = f'''lake_replication.admit_native_snapshot_keeper(1,1,{guard_pid},
                    'public.native_copy_fixture'::regclass,{exporter_pid}{limits})'''
        admission.query(f'''DO $$ BEGIN
            PERFORM {admit};
            RAISE EXCEPTION 'keeper was admitted without its retained slot';
            EXCEPTION WHEN object_not_in_prerequisite_state THEN
                IF SQLERRM <> 'native snapshot keeper admission lost retained_slot' THEN RAISE; END IF;
        END $$''')
        assert admission.query('SELECT attempt_id FROM lake_replication.native_snapshot_status') == []
        controller.query("SELECT pg_create_logical_replication_slot('native_copy_retained','pgoutput')")
        before = controller.query(slot_state)
        refuse(controller, 'lake_replication.set_native_keeper_wal_limit(-1)', '22023')
        controller.query('BEGIN ISOLATION LEVEL REPEATABLE READ')
        refuse(controller, 'lake_replication.set_native_keeper_wal_limit(0)', '25001')
        controller.query('ROLLBACK')
        controller.query('SELECT lake_replication.set_native_keeper_wal_limit(0)')
        refuse(admission, admit, '53000')
        assert controller.query(slot_state) == before
        assert controller.query('SELECT attempt_id FROM lake_replication.native_snapshot_status') == []
        controller.query('SELECT lake_replication.set_native_keeper_wal_limit(NULL)')
        attempt, temporary = admission.query(f'SELECT * FROM {admit}')[0].split('|')
        attempt = int(attempt)
        stage_relation = f'lake_replication.native_snapshot_stage_{attempt}'
        check = f'lake_replication.check_native_snapshot_keeper(1,1,{attempt}'
        reconcile = f'SELECT lake_replication.reconcile_native_snapshot_keeper(1,{attempt})'
        assert controller.query(f'SELECT {check})') == ['f']
        assert controller.query(reconcile) == ['f']
        position, snapshot = export_snapshot(exporter, temporary)
        observe = f"{check},'{snapshot}','{position}')"
        assert admission.query(f"SELECT {check},'{snapshot}','0/0')") == ['f']
        assert admission.query(f'SELECT {observe}') == ['t']
        assert admission.query(f'SELECT {observe}') == ['t']
        admission.query(f'''DO $$ BEGIN
            PERFORM lake_replication.assert_native_snapshot_reservation(1,1,'{position}');
            RAISE EXCEPTION 'resumable keeper passed bounded activation';
            EXCEPTION WHEN insufficient_privilege THEN NULL;
        END $$''')
        admission.close()
        admission = None
        controller.query(f"UPDATE {SOURCE} SET note='live' WHERE id=1")
        expected = [f'{key}|original' for key in keys]
        if stages_pages:
            exercise_attachments(psql, controller, attempt, guard_pid, snapshot)
            exercise_activation_rejections(controller, attempt, verified=False)
            exercise_verification(psql, controller, attempt, stage_relation, snapshot, finish=fault == 'exporter')
            if fault == 'exporter':
                exercise_activation_rejections(controller, attempt, verified=True)
        reader.query(import_sql(snapshot))
        assert reader.query(f'SELECT id,note FROM {SOURCE} ORDER BY id') == expected
        assert controller.query(f'SELECT {check})') == ['t']
        assert controller.query(f'SELECT attempt_id FROM lake_replication.native_snapshot_status') == [str(attempt)]
        controller.query(f'''DO $$ BEGIN
            PERFORM lake_replication.set_native_snapshot_limits(0,NULL,NULL);
            RAISE EXCEPTION 'keeper reservation was omitted from the copy limit';
            EXCEPTION WHEN insufficient_resources THEN NULL;
        END $$''')
        assert controller.query('''DO $$ BEGIN
            DELETE FROM lake_replication.worker_launch_config WHERE subscription_id=1;
            RAISE EXCEPTION 'active keeper allowed launch removal';
            EXCEPTION WHEN restrict_violation THEN NULL;
        END $$''') == []
        if fault == 'restart':
            old_start = controller.query('SELECT pg_postmaster_start_time()')
            restart()
            controller.close()
            controller = Session(psql)
            assert controller.query('SELECT pg_postmaster_start_time()') != old_start
            assert controller.query(f"SELECT count(*) FROM pg_replication_slots WHERE slot_name='{temporary}'") == ['0']
            assert controller.query(slot_state) == before
            assert controller.query('SELECT attempt_id FROM lake_replication.native_snapshot_status') == [str(attempt)]
            assert controller.query(f'SELECT id,note FROM {stage_relation} ORDER BY id') == expected
            assert controller.query(f'''SELECT next_chunk,complete,verified_next_chunk,verified
                FROM lake_replication.native_snapshot_copy_progress WHERE attempt_id={attempt}''') == ['3|t|1|f']
            assert controller.query(f'''SELECT count(*) FROM lake_replication.native_snapshot_chunk_receipts
                WHERE attempt_id={attempt}''') == ['3']
            assert controller.query(f'SELECT count(*) FROM {verifier_progress(attempt)}') == ['0']
            assert controller.query(reconcile) == ['t']
            assert controller.query(reconcile) == ['t']
            assert controller.query(f"SELECT to_regclass('{stage_relation}') IS NULL") == ['t']
            assert controller.query('SELECT attempt_id FROM lake_replication.native_snapshot_status') == []
            assert controller.query(f"""SELECT invalidation_reason,released_at IS NOT NULL FROM
                lake_replication.native_snapshot_keepers WHERE attempt_id={attempt}""") == ['guard|t']
            assert controller.query(slot_state) == before
            controller.query("SELECT pg_drop_replication_slot('native_copy_retained')")
            print('Restart invalidated keeper, preserved retained history and released its reservation once')
            return
        if fault == 'exporter':
            assert exporter.query('IDENTIFY_SYSTEM')
            assert controller.query(f'''SELECT active FROM pg_replication_slots
                WHERE slot_name='{temporary}' AND active_pid={exporter_pid}''') == ['t']
            refuse(controller, f'lake_replication.assert_native_snapshot_copier(1,1,{attempt},3)', '42501')
            assert controller.query(f'''SELECT invalidation_reason IS NULL
                FROM lake_replication.native_snapshot_keepers WHERE attempt_id={attempt}''') == ['t']
            assert controller.query(f'''SELECT lake_replication.activate_native_snapshot(
                1,1,{attempt},'{SOURCE}'::regclass) IS NULL''') == ['t']
            assert controller.query(f'SELECT count(*) FROM {verifier_progress(attempt)}') == ['0']
        elif fault == 'guard':
            guard.query('ROLLBACK; BEGIN READ ONLY; LOCK TABLE public.native_copy_fixture IN ACCESS SHARE MODE')
            assert controller.query(f'SELECT {check})') == ['f']
        else:
            controller.query('UPDATE lake_replication.native_registration SET generation=2')
            controller.query(f'''DO $$ BEGIN
                PERFORM {check});
                RAISE EXCEPTION 'obsolete keeper generation was authorized';
                EXCEPTION WHEN insufficient_privilege THEN NULL;
            END $$''')
        assert reader.query(f'SELECT id,note FROM {SOURCE} ORDER BY id') == expected
        assert controller.query(reconcile) == ['f']
        assert controller.query(f'''SELECT invalidation_reason,released_at IS NULL
            FROM lake_replication.native_snapshot_keepers WHERE attempt_id={attempt}''') == [f'{fault}|t']
        assert controller.query(f'SELECT attempt_id FROM lake_replication.native_snapshot_status') == [str(attempt)]
        assert controller.query(f'SELECT pg_terminate_backend({guard_pid},5000)') == ['t']
        assert controller.query(reconcile) == ['f']
        assert controller.query(f'SELECT pg_terminate_backend({exporter_pid},5000)') == ['t']
        if fault == 'guard':
            # A live reader must not trap the supervisor inside the cleanup
            # transaction. The charge and original stage survive every refusal.
            blocked = Session(psql)
            try:
                blocked.query(f'BEGIN; LOCK TABLE {stage_relation} IN ACCESS SHARE MODE')
                refuse(controller, reconcile.removeprefix('SELECT '), '55P03')
            finally:
                blocked.close()
            for mutation, code in (
                ('DELETE FROM lake_replication.native_snapshot_reservations', '55000'),
                ('DELETE FROM lake_replication.native_snapshot_copy_progress', 'P0002'),
                ("UPDATE lake_replication.native_snapshot_copy_progress SET stage_name='native_snapshot_limits',"
                 "stage_relation='lake_replication.native_snapshot_limits'::regclass", '55000'),
                (f'ALTER TABLE {stage_relation} DISABLE TRIGGER native_snapshot_sealed_stage', '55000'),
            ):
                controller.query(f'BEGIN; {mutation}')
                refuse(controller, reconcile.removeprefix('SELECT '), code)
                controller.query('ROLLBACK')
                assert controller.query('SELECT attempt_id FROM lake_replication.native_snapshot_status') == [str(attempt)]
                assert controller.query(f"SELECT to_regclass('{stage_relation}') IS NOT NULL") == ['t']
        # Neither policy may trap a discarded stage and its reservation.
        controller.query('BEGIN; SELECT lake_replication.set_native_keeper_wal_limit(0); '
                         'SELECT lake_replication.set_native_filesystem_limits(2147483648,2147483648)')
        assert controller.query(reconcile) == ['t']
        controller.query('ROLLBACK')
        assert controller.query(f'SELECT attempt_id FROM lake_replication.native_snapshot_status') == [str(attempt)]
        assert controller.query(f"SELECT to_regclass('{stage_relation}') IS NOT NULL") == ['t']
        assert controller.query(reconcile) == ['t']
        assert controller.query(reconcile) == ['t']
        assert controller.query(f"SELECT to_regclass('{stage_relation}') IS NULL") == ['t']
        assert controller.query(f'''SELECT NOT EXISTS (SELECT FROM lake_replication.native_snapshot_copy_progress
                WHERE attempt_id={attempt})
            AND NOT EXISTS (SELECT FROM lake_replication.native_snapshot_chunk_receipts
                WHERE attempt_id={attempt})''') == ['t']
        assert controller.query('SELECT attempt_id FROM lake_replication.native_snapshot_status') == []
        assert controller.query(f'''SELECT invalidation_reason,released_at IS NOT NULL
            FROM lake_replication.native_snapshot_keepers WHERE attempt_id={attempt}''') == [f'{fault}|t']
        assert controller.query(slot_state) == before
        controller.query('BEGIN')
        assert controller.query('DELETE FROM lake_replication.worker_launch_config RETURNING subscription_id') == ['1']
        controller.query('ROLLBACK')
        reader.query('ROLLBACK')
        controller.query("SELECT pg_drop_replication_slot('native_copy_retained')")
    finally:
        for connection in (reader, admission, exporter, guard, controller):
            if connection is not None:
                connection.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('connection_string', help='superuser connection to a disposable PostgreSQL cluster')
    args = parser.parse_args()
    if args.connection_string.startswith(('postgresql://', 'postgres://')) or '=' not in args.connection_string:
        parser.error('use keyword/value conninfo and keep passwords out of the command line')
    psql = ['psql', '-XAtq', '-v', 'ON_ERROR_STOP=1']
    exercise(psql + ['--dbname', args.connection_string + ' replication=false'],
             psql + ['--dbname', args.connection_string +
                     ' replication=database application_name=lake_direct_snapshot_owner'])
    print('Native snapshot reservation checks passed')
