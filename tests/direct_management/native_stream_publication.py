"""Exercise the generated managed stream publication SQL with a heap mirror."""
import argparse
from pathlib import Path
import subprocess
import sys
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[2]


def exercise(connection):
    if not __debug__:
        raise RuntimeError('stream publication fixture requires Python assertions')

    suffix = uuid4().hex
    worker = f'stream_worker_{suffix}'
    outsider = f'stream_outsider_{suffix}'
    psql = ['psql', '-XAtqw', '-v', 'ON_ERROR_STOP=1', '-v', 'VERBOSITY=verbose', '--dbname', connection]

    def sql(statement, *, role=None, error=None):
        if role:
            statement = f'SET SESSION AUTHORIZATION {role};\n' + statement
        result = subprocess.run(psql, input=statement, text=True, capture_output=True)
        if error:
            assert result.returncode != 0 and error in result.stderr, result
        else:
            assert result.returncode == 0, result
        return result.stdout.strip()

    extension = ROOT / 'extensions/lake_replication'
    rendered = subprocess.check_output(
        [sys.executable, extension / 'build-native-control.py',
         ROOT / 'experiments/wal_direct/install.sql', extension / 'native-control.sql'],
        text=True,
    )
    start = rendered.index('CREATE FUNCTION lake_replication.install_native_control(')
    end = rendered.index('REVOKE ALL ON FUNCTION lake_replication.install_native_control(bigint) FROM PUBLIC;', start)
    installer = rendered[start:end]
    functions = '''lake_direct_1.stream_begin(pg_lsn), lake_direct_1.stream_apply(jsonb),
        lake_direct_1.stream_finish(pg_lsn,pg_lsn,pg_lsn,bigint,bigint,bigint,text),
        lake_direct_1.stream_advance(pg_lsn)'''

    # Stub the controller and replace only the payload writer after installation.
    sql(f"""
        BEGIN;
        CREATE ROLE {worker};
        CREATE ROLE {outsider};
        CREATE SCHEMA lake_replication;
        CREATE TABLE lake_replication.native_registration (
            subscription_id bigint PRIMARY KEY, worker_oid oid NOT NULL, slot_name name NOT NULL,
            publication name NOT NULL, system_identifier numeric(20,0) NOT NULL, database_oid oid NOT NULL,
            timeline bigint NOT NULL, publication_strategy text NOT NULL, snapshot_mode text DEFAULT 'bounded',
            schema_evolution text DEFAULT 'strict'
        );
        INSERT INTO lake_replication.native_registration
        SELECT 1, '{worker}'::regrole, 'slot', 'pub', (pg_control_system()).system_identifier,
            (SELECT oid FROM pg_database WHERE datname=current_database()),
            (pg_control_checkpoint()).timeline_id, 'ordered';
        CREATE FUNCTION lake_replication.assert_native_worker(bigint,bigint) RETURNS void LANGUAGE plpgsql AS $$
        BEGIN
            IF session_user <> '{worker}' OR $1 <> 1 OR $2 IS DISTINCT FROM 2::bigint THEN
                RAISE EXCEPTION 'worker denied' USING ERRCODE='42501';
            END IF;
        END $$;
        CREATE FUNCTION lake_replication.reserve_native_snapshot(bigint,bigint,integer,oid[],integer)
            RETURNS void LANGUAGE sql AS 'SELECT';
        CREATE TABLE lake_replication.native_spill_generations AS
            SELECT subscription_id, system_identifier, database_oid, timeline, gen_random_uuid() AS stream_id,
                   1::bigint AS generation, true AS obsolete FROM lake_replication.native_registration;
        CREATE FUNCTION lake_replication.pin_native_spill_settings(bigint,bigint,jsonb)
            RETURNS boolean LANGUAGE sql AS 'SELECT false';
        CREATE FUNCTION lake_replication.native_spill_owner(bigint,bigint)
            RETURNS TABLE(system_identifier text,database_oid text,subscription_id bigint,stream_id uuid,generation bigint)
            LANGUAGE plpgsql AS $$
            BEGIN
                PERFORM lake_replication.assert_native_worker($1,$2);
                RETURN QUERY SELECT g.system_identifier::text,g.database_oid::text,g.subscription_id,g.stream_id,$2
                    FROM lake_replication.native_spill_generations g WHERE g.subscription_id=$1;
            END $$;
        CREATE FUNCTION lake_replication.sample_native_worker(bigint,bigint,bigint,bigint,bigint)
            RETURNS void LANGUAGE sql AS 'SELECT';
        CREATE FUNCTION lake_replication.sample_native_spill(bigint,bigint,bigint,bigint,jsonb)
            RETURNS void LANGUAGE sql AS 'SELECT';
        REVOKE ALL ON FUNCTION lake_replication.sample_native_spill(bigint,bigint,bigint,bigint,jsonb) FROM PUBLIC;
        CREATE FUNCTION lake_replication.report_native_buffer_limit(bigint,bigint)
            RETURNS void LANGUAGE sql AS 'SELECT';
        CREATE FUNCTION lake_replication.report_native_retry_exhausted(bigint,bigint)
            RETURNS void LANGUAGE sql AS 'SELECT';
        CREATE FUNCTION lake_replication.lock_insert_group_targets(regclass[])
            RETURNS boolean LANGUAGE sql AS 'SELECT true';
        {installer}
        SELECT lake_replication.install_native_control(1);
        CREATE TABLE public.mirror(id integer PRIMARY KEY);
        CREATE OR REPLACE FUNCTION lake_direct_1.apply_payload(p_changes jsonb) RETURNS bigint LANGUAGE sql AS $$
            WITH applied AS (
                INSERT INTO public.mirror SELECT value::integer FROM jsonb_array_elements_text(p_changes)
                RETURNING id
            ) SELECT count(*) FROM applied;
        $$;
        INSERT INTO lake_direct_1.stream
            (id, slot_name, publication, system_identifier, database_oid, timeline, published_lsn, replay_lsn)
        SELECT 1, slot_name, publication, system_identifier::text, database_oid, timeline, '0/10', '0/10'
        FROM lake_replication.native_registration WHERE subscription_id=1;
        COMMIT;
    """)
    try:
        assert sql("""
            SELECT count(*) FILTER (WHERE p.prosecdef) > 0,
                bool_and(COALESCE('search_path=pg_catalog,pg_temp' = ANY (
                    SELECT replace(setting, ' ', '') FROM unnest(p.proconfig) AS setting
                ), false)),
                NOT EXISTS (
                    SELECT FROM pg_proc AS routine
                    CROSS JOIN LATERAL aclexplode(COALESCE(routine.proacl, acldefault('f', routine.proowner))) AS acl
                    WHERE routine.pronamespace = 'lake_direct_1'::regnamespace AND routine.prosecdef
                      AND acl.grantee = 0 AND acl.privilege_type = 'EXECUTE'
                )
            FROM pg_proc AS p
            WHERE p.pronamespace = 'lake_direct_1'::regnamespace
              AND (p.prosecdef OR p.proname IN ('shape', 'descriptor'));
        """) == 't|t|t'
        signature = 'lake_replication.sample_native_spill(bigint,bigint,bigint,bigint,jsonb)'
        assert sql(f"""
            SELECT has_function_privilege('{worker}', '{signature}', 'EXECUTE'),
                has_function_privilege('{outsider}', '{signature}', 'EXECUTE');
        """) == 't|f'
        assert sql(f"""
            SELECT has_function_privilege('{worker}', 'lake_direct_1.stream_begin(pg_lsn)', 'EXECUTE'),
                has_table_privilege('{worker}', 'lake_direct_1.stream_transaction', 'SELECT');
        """) == 'f|f'
        assert sql(f"""
            SELECT has_function_privilege('{worker}', 'lake_direct_1.stream_retire(bigint)', 'EXECUTE'),
                has_function_privilege('{worker}', 'lake_direct_1.stream_predecessor(bigint,bigint)', 'EXECUTE');
        """) == 'f|f'
        sql(f"""
            GRANT EXECUTE ON FUNCTION lake_direct_1.stream_predecessor(bigint,bigint) TO {worker}, {outsider};
            GRANT EXECUTE ON FUNCTION {functions} TO {worker}, {outsider};
            GRANT USAGE ON SCHEMA lake_direct_1 TO {outsider};
        """)

        predecessor = 'SELECT generation FROM lake_direct_1.stream_predecessor(2,1);'
        denied = '42501: native spill predecessor is not an obsolete generation'
        sql(predecessor, role=outsider, error='42501: worker denied')
        assert sql(predecessor, role=worker) == '1'
        sql(predecessor.replace('(2,1)', '(2,2)'), role=worker, error=denied)
        for change in ('obsolete=false', 'timeline=timeline+1', 'database_oid=0', 'generation=3'):
            sql('BEGIN; UPDATE lake_replication.native_spill_generations SET ' + change
                + f'; SET SESSION AUTHORIZATION {worker}; ' + predecessor, error=denied)
        assert sql(predecessor, role=worker) == '1'

        transaction = "BEGIN; SET LOCAL lake_replication.native_generation='2';"
        begin = transaction + "SELECT lake_direct_1.stream_begin('0/10');"
        apply = "SELECT lake_direct_1.stream_apply('[4]');"
        finish = """SELECT lake_direct_1.stream_finish('0/10','0/11','0/12',1,10,1,repeat('a',64));"""
        publish = "SELECT lake_direct_1.publish('0/12','0/13','0/14','[5]',1);"
        advance = transaction + "SELECT lake_direct_1.stream_advance('0/12'); COMMIT;"
        checkpoint = """SELECT published_lsn,replay_lsn,commits,publications,
            last_large_rows,last_large_bytes,last_large_chunks FROM lake_direct_1.stream;"""
        ordinary_refusal = '55000: ordinary publication requires completed stream recovery'

        sql(begin, role=outsider, error='42501: worker denied')
        sql(begin.replace("'2'", "'1'"), role=worker, error='42501: worker denied')
        sql(begin + apply + 'COMMIT;', role=worker, error='55000: native streamed publication has no receipt')
        sql(begin + apply + finish.replace(',1,10,', ',2,10,') + 'COMMIT;',
            role=worker, error='55000: streamed publication receipt does not match applied changes')
        sql(begin + apply + "SELECT lake_direct_1.publish('0/10','0/11','0/12','[5]',1);",
            role=worker, error=ordinary_refusal)
        assert sql('TABLE public.mirror;') == ''
        assert sql(checkpoint) == '0/10|0/10|0|0|||'

        assert sql(begin + apply + finish + 'COMMIT;', role=worker) == 't\nt\nt'
        assert sql('TABLE public.mirror;') == '4'
        assert sql(checkpoint) == '0/12|0/10|1|1|1|10|1'
        assert sql('SELECT last_digest FROM lake_direct_1.stream;') == 'sha256:' + 'a' * 64
        assert sql('SELECT count(*) FROM lake_direct_1.stream_transaction;') == '0'

        sql(transaction + publish, role=worker, error=ordinary_refusal)
        sql(advance.replace('0/12', '0/13'), role=worker, error='55000: invalid streamed replay floor advance')
        assert sql('TABLE public.mirror;') == '4'
        assert sql(checkpoint) == '0/12|0/10|1|1|1|10|1'
        assert sql(advance, role=worker) == 't'
        assert sql(checkpoint) == '0/12|0/12|1|1|1|10|1'

        sql("UPDATE lake_replication.native_registration SET slot_name='other';")
        sql(advance, role=worker, error='55000: native streamed publication has invalid stream state')
        sql("UPDATE lake_replication.native_registration SET slot_name='slot', publication_strategy='grouped';")
        sql(advance, role=worker, error='55000: native streamed publication requires ordered strategy')
        sql("UPDATE lake_replication.native_registration SET publication_strategy='ordered';")

        assert sql(transaction + publish + 'COMMIT;', role=worker) == 't'
        assert sql('SELECT id FROM public.mirror ORDER BY id;') == '4\n5'
        assert sql(checkpoint) == '0/14|0/14|2|2|1|10|1'
    finally:
        sql(f'DROP OWNED BY {worker}, {outsider}; DROP ROLE {worker}, {outsider};')

    print('PASS managed stream publication SQL with a heap mirror')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('connection', help='superuser libpq conninfo for a disposable PostgreSQL 18 database')
    exercise(parser.parse_args().connection)
