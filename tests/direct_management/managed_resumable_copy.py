#!/usr/bin/env python3
"""Run the internal managed resumable copy controller on a disposable primary."""
import argparse
from contextlib import ExitStack
import json
import uuid

from native_snapshot_chunks import KEYS, sql_key, sql_literal
from native_snapshot_copier_claim import refuse
from native_snapshot_exporter import export_snapshot, import_sql
from native_snapshot_iceberg_activation import escaped_conninfo
from native_snapshot_keeper import session


SCHEMA = 'lake_replication'
WORKER_ENTRIES = ', '.join(f'{SCHEMA}.{signature}' for signature in (
    'reserve_resumable_copy(bigint,bigint,integer,integer,integer,integer,bigint,integer)',
    'record_resumable_export(bigint,bigint,bigint,text,pg_lsn)',
    'resumable_copy_boundary(bigint,bigint,bigint,bigint)',
    'stage_resumable_page(bigint,bigint,bigint,bigint,bigint,bigint,jsonb,boolean)',
))


def backend(connection):
    pid, = connection.query('SELECT pg_backend_pid()')
    return int(pid)


def boundary(connection, attempt, epoch):
    result, = connection.query(f'''SELECT to_jsonb(progress)
        FROM {SCHEMA}.resumable_copy_boundary({attempt},{epoch}) progress''')
    return json.loads(result)


def read_page(reader, progress):
    source = progress['source_table']  # SQL-formatted by the extension
    key = '"' + progress['key_name'].replace('"', '""') + '"'
    after = progress['after_key']
    where = '' if after is None else f'WHERE {key}>{sql_key(after)}'
    rows_limit, bytes_limit = progress['page_rows'], progress['page_bytes']
    result, = reader.query(f'''WITH source_page AS MATERIALIZED (
        SELECT * FROM ONLY {source} {where} ORDER BY {key} LIMIT {rows_limit + 1}
    ), encoded AS MATERIALIZED (
        SELECT {key} AS row_key,to_jsonb(source_row) AS row_data FROM source_page source_row
    ), measured AS (
        SELECT row_key,row_data,sum(octet_length(row_data::text)+2) OVER (ORDER BY row_key) AS bytes,
            row_number() OVER (ORDER BY row_key) AS ordinal FROM encoded
    ) SELECT jsonb_build_array(
        coalesce(jsonb_agg(row_data ORDER BY row_key) FILTER (WHERE ordinal <= {rows_limit} AND bytes <= {bytes_limit}),'[]'),
        count(*) FILTER (WHERE ordinal > {rows_limit} OR bytes > {bytes_limit})=0) FROM measured''')
    rows, terminal = json.loads(result)
    if not rows and not terminal:
        raise RuntimeError('a source row exceeds the encoded page byte limit')
    return rows, terminal


def stage(attempt, epoch, progress, page):
    rows, terminal = page
    payload = sql_literal(json.dumps(rows, ensure_ascii=False, separators=(',', ':')))
    return (f'SELECT {SCHEMA}.stage_resumable_page({attempt},{epoch},{progress["next_page"]},'
            f'{sql_key(progress["after_key"])},{payload}::jsonb,{str(terminal).lower()})')


def setup_subscription(control, source, target, worker, slot, conninfo):
    namespace = source.split('.')[0]
    publication = slot + '_pub'
    keys = ','.join(map(sql_key, KEYS))
    control.query(f'''CREATE ROLE {worker} LOGIN;
        CREATE SCHEMA {namespace}; CREATE SCHEMA {target};
        CREATE TABLE {source} (id bigint PRIMARY KEY,note text);
        INSERT INTO {source} SELECT id,'original' FROM unnest(ARRAY[{keys}]) ids(id);
        GRANT USAGE ON SCHEMA {namespace} TO {worker};
        GRANT SELECT ON {source} TO {worker};
        CREATE PUBLICATION {publication} FOR TABLE {source}''')
    control.query(f'''CREATE SUBSCRIPTION {slot} CONNECTION {sql_literal(conninfo)}
        PUBLICATION {publication} WITH (lake_target='iceberg',lake_publication_mode='native',
            lake_native_worker='{worker}',lake_target_schema='{target}')''')
    sub_id, generation = map(int, control.query(f'''SELECT subscription_id,generation
        FROM {SCHEMA}.native_registration WHERE slot_name='{slot}' AND running''')[0].split('|'))
    control.query(f"SELECT pg_create_logical_replication_slot('{slot}','pgoutput')")
    control.query(f"UPDATE {SCHEMA}.native_registration SET slot_state='ready' WHERE subscription_id={sub_id}")
    return sub_id, generation


def exercise(connection):
    psql = ['psql', '-XAtq', '-v', 'ON_ERROR_STOP=1', '-v', 'VERBOSITY=verbose']
    ordinary = psql + ['--dbname', connection + ' replication=false']
    replication = psql + ['--dbname', connection + ' replication=database application_name=lake_direct_snapshot_owner']
    name = 'managed_copy_' + uuid.uuid4().hex[:10]
    source, target, worker, slot = name + '.source_rows', name + '_target', name + '_worker', name + '_slot'
    other_source, other_target, other_worker, other_slot = (
        name + '_other.source_rows', name + '_other_target', name + '_other_worker', name + '_other_slot')
    with ExitStack() as outer:
        control = session(outer, ordinary)
        db, port, login = control.query('SELECT current_database(); SHOW port; SELECT session_user')
        local = (f'host=127.0.0.1 port={int(port)} dbname={escaped_conninfo(db)} '
                 f'user={escaped_conninfo(login)} sslmode=disable')
        # The SQL utility hook is loaded independently of automatic launch.
        # Deregister only in the disposable fixture database before making rows runnable.
        assert control.query(f"SELECT NOT EXISTS (SELECT FROM {SCHEMA}.subscriptions)") == ['t']
        control.query("LOAD 'lake_replication'; SELECT extension_base.deregister_worker('lake_replication launcher',true)")
        control.query(f'SELECT {SCHEMA}.set_native_snapshot_limits(1,1048576,1048576)')
        try:
            sub_id, generation = setup_subscription(control, source, target, worker, slot, local)
            other_id, other_generation = setup_subscription(control, other_source, other_target, other_worker, other_slot, local)
            original = f'{sub_id},{generation}'
            other = f'{other_id},{other_generation}'
            control.query(f'GRANT EXECUTE ON FUNCTION {WORKER_ENTRIES} TO {worker},{other_worker}')
            feedback = f'''SELECT jsonb_build_array(restart_lsn,confirmed_flush_lsn,active,temporary,invalidation_reason)
                FROM pg_replication_slots WHERE slot_name='{slot}' '''
            retained = control.query(feedback)
            assert len(retained) == 1

            def worker_session(stack, role=worker):
                result = session(stack, psql + ['--dbname', connection + f' replication=false user={role}'])
                assert result.query('SELECT session_user') == [role]
                result.query("SET default_transaction_isolation='read committed'; SET synchronous_commit=on")
                return result

            def terminate(connection):
                pid = backend(connection)
                assert control.query(f'SELECT pg_terminate_backend({pid},5000)') == ['t']
                return pid

            def attach(attempt, previous, connection):
                pid = backend(connection)
                started, = control.query(f'SELECT backend_start FROM pg_stat_activity WHERE pid={pid}')
                return (f'SELECT {SCHEMA}.attach_resumable_copier({attempt},{previous},'
                        f'{pid},{sql_literal(started)}::timestamptz)')

            def check_mirror():
                assert control.query(f'''SELECT NOT EXISTS (SELECT FROM pg_class c JOIN pg_namespace n
                      ON n.oid=c.relnamespace WHERE n.nspname='{target}')
                    AND NOT EXISTS (SELECT FROM {SCHEMA}.native_receipt({sub_id}))
                    AND NOT EXISTS (SELECT FROM {SCHEMA}.native_target_identity WHERE subscription_id={sub_id})''') == ['t']
                assert control.query(feedback) == retained

            def run_attempt(fault):
                nonlocal generation, original
                with ExitStack() as connections:
                    keeper = worker_session(connections)
                    guard = worker_session(connections)
                    exporter = session(connections, replication)
                    copier = worker_session(connections)
                    other_login = worker_session(connections, other_worker)
                    guard.query(f'BEGIN READ ONLY; LOCK TABLE ONLY {source} IN ACCESS SHARE MODE')
                    exporter_pid = backend(exporter)
                    assert keeper.query(f'SELECT activated FROM {SCHEMA}.prepare_native_worker({original})') == ['f']
                    reserve = (f'SELECT * FROM {SCHEMA}.reserve_resumable_copy({original},{backend(guard)},'
                               f'{exporter_pid},2,128,8192,240)')
                    attempt_id, temporary = keeper.query(reserve)[0].split('|')
                    attempt = f'{original},{int(attempt_id)}'
                    assert control.query(f"SELECT NOT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name='{temporary}')") == ['t']
                    position, snapshot = export_snapshot(exporter, temporary)
                    keeper.query(f'''SELECT {SCHEMA}.record_resumable_export({attempt},{sql_literal(snapshot)},'{position}')''')
                    check_mirror()

                    refuse(control, attach(attempt, 0, other_login), '42501')
                    assert control.query(attach(attempt, 0, copier)) == ['1']
                    first = boundary(copier, attempt, 1)
                    assert (first['next_page'], first['after_key'], first['snapshot_name']) == (0, None, snapshot)
                    copier_boundary = f'SELECT {SCHEMA}.resumable_copy_boundary({attempt},1)'
                    refuse(keeper, copier_boundary, '42501')
                    refuse(other_login, copier_boundary, '42501')
                    refuse(copier, f'SELECT * FROM {SCHEMA}.native_snapshot_stage_{int(attempt_id)}', '42501')
                    refuse(copier, attach(attempt, 1, keeper), '42501')

                    reader = worker_session(connections)
                    reader.query(import_sql(snapshot))
                    page = read_page(reader, first)
                    write_first = stage(attempt, 1, first, page)
                    stage_table = f'{SCHEMA}.native_snapshot_stage_{int(attempt_id)}'
                    receipt = f'{SCHEMA}.native_resumable_receipt WHERE attempt_id={int(attempt_id)}'
                    if fault == 'replace':
                        copier.query('BEGIN')
                        copier.query(write_first)
                        assert control.query(f'SELECT count(*) FROM {stage_table}; SELECT count(*) FROM {receipt}') == ['0','0']
                        terminate(copier)
                        assert control.query(f'SELECT count(*) FROM {stage_table}; SELECT count(*) FROM {receipt}') == ['0','0']
                        assert control.query(f'SELECT count(*) FROM {SCHEMA}.native_snapshot_status WHERE keeper_owned') == ['1']
                        refuse(control, f'SELECT {SCHEMA}.set_native_snapshot_limits(0,1048576,1048576)', '53000')

                        # Exercise shared admission with another genuine managed registration.
                        other_guard = worker_session(connections, other_worker)
                        other_exporter = session(connections, replication)
                        other_guard.query(f'BEGIN READ ONLY; LOCK TABLE ONLY {other_source} IN ACCESS SHARE MODE')
                        other_exporter_pid = backend(other_exporter)
                        other_login.query(f'SELECT activated FROM {SCHEMA}.prepare_native_worker({other})')
                        refuse(other_login, f'''SELECT {SCHEMA}.reserve_resumable_copy({other},{backend(other_guard)},
                            {other_exporter_pid},2,128,8192,60)''', '53000')
                        refuse(other_login, f'''SELECT {SCHEMA}.reserve_native_snapshot({other},{backend(other_guard)},
                            ARRAY['{other_source}'::regclass::oid],{other_exporter_pid})''', '53000')
                        other_guard.close()
                        other_exporter.close()

                        copier = worker_session(connections)
                        assert control.query(attach(attempt, 1, copier)) == ['2']
                        assert boundary(copier, attempt, 2) == first
                        copier.query('BEGIN')
                        copier.query(stage(attempt, 2, first, page))
                        replacement = worker_session(connections)
                        control.query("SET lock_timeout='100ms'")
                        refuse(control, attach(attempt, 2, replacement), '55P03')
                        control.query('RESET lock_timeout')
                        copier.query('COMMIT')  # discard the command result
                        terminate(copier)
                        assert control.query(f'''SELECT after_key,last_key,row_count,terminal FROM {receipt}''') == [f'|{KEYS[1]}|2|f']
                        control.query(f"UPDATE {source} SET note='later'; INSERT INTO {source} VALUES (8,'new')")
                        assert control.query(attach(attempt, 2, replacement)) == ['3']
                        refuse(control, attach(attempt, 2, keeper), '55000')
                        refuse(replacement, copier_boundary, '42501')
                        progress = boundary(replacement, attempt, 3)
                        assert (progress['next_page'], progress['after_key'], progress['snapshot_name']) == (1, KEYS[1], snapshot)
                        final_copier = worker_session(connections)
                        assert control.query(attach(attempt, 3, final_copier)) == ['4']
                        refuse(replacement, f'SELECT {SCHEMA}.resumable_copy_boundary({attempt},3)', '42501')
                        assert boundary(final_copier, attempt, 4) == progress
                        replacement_reader = worker_session(connections)
                        replacement_reader.query(import_sql(progress['snapshot_name']))
                        while not progress['complete']:
                            final_copier.query(stage(attempt, 4, progress, read_page(replacement_reader, progress)))
                            progress = boundary(final_copier, attempt, 4)
                        assert control.query(f"SELECT key,row_data->>'note' FROM {stage_table} ORDER BY key") == [
                            f'{key}|original' for key in KEYS]
                        assert control.query(f'SELECT count(*),sum(row_count),bool_or(terminal) FROM {receipt}') == ['2|4|t']
                    else:
                        copier.query(write_first)
                        next_page = boundary(copier, attempt, 1)
                        continuation = stage(attempt, 1, next_page, read_page(reader, next_page))
                        if fault == 'commit_guard':
                            copier.query('BEGIN')
                            copier.query(continuation)
                            guard.query('ROLLBACK')
                            try:
                                copier.query('COMMIT')
                            except RuntimeError as error:
                                assert '55000:' in str(error) and 'guard transaction was lost' in str(error), error
                            else:
                                raise AssertionError('commit accepted a page after guard loss')
                        elif fault == 'exporter':
                            assert control.query(f'SELECT pg_terminate_backend({exporter_pid},5000)') == ['t']
                        elif fault == 'guard':
                            guard.query(f'ROLLBACK; BEGIN READ ONLY; LOCK TABLE ONLY {source} IN ACCESS SHARE MODE')
                        elif fault == 'generation':
                            control.query(f'UPDATE {SCHEMA}.worker_launch_config SET config_generation=config_generation+1 WHERE subscription_id={sub_id}')
                            generation += 1
                            original = f'{sub_id},{generation}'
                        if fault != 'commit_guard':
                            refuse(copier, continuation, '42501' if fault == 'generation' else '55000')
                        assert control.query(f'SELECT count(*) FROM {stage_table}; SELECT count(*) FROM {receipt}') == ['2','1']
                    check_mirror()
                    assert control.query(f'SELECT {SCHEMA}.cleanup_resumable_copy({sub_id},{int(attempt_id)})') == ['f']
                assert control.query(f'SELECT {SCHEMA}.cleanup_resumable_copy({sub_id},{int(attempt_id)})') == ['t']
                assert control.query(f'''SELECT to_regclass('{stage_table}') IS NULL
                    AND NOT EXISTS (SELECT FROM {receipt})
                    AND NOT EXISTS (SELECT FROM {SCHEMA}.native_snapshot_status WHERE keeper_owned)''') == ['t']
                check_mirror()
                print(f'{fault}: staged rows, receipts, cleanup, retained feedback and mirror visibility checked')

            for fault in ('replace', 'exporter', 'guard', 'commit_guard', 'generation'):
                run_attempt(fault)
        finally:
            control.query(f'''DROP SUBSCRIPTION IF EXISTS {slot}; DROP SUBSCRIPTION IF EXISTS {other_slot};
                DROP PUBLICATION IF EXISTS {slot}_pub,{other_slot}_pub;
                DROP SCHEMA IF EXISTS {name},{name}_other,{target},{other_target} CASCADE;
                DROP OWNED BY {worker},{other_worker}; DROP ROLE {worker},{other_worker};
                SELECT {SCHEMA}.set_native_snapshot_limits(NULL,NULL,NULL)''')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('conninfo', help='keyword/value libpq connection string for a disposable PostgreSQL 18 primary')
    args = parser.parse_args()
    if args.conninfo.startswith(('postgresql://', 'postgres://')) or '=' not in args.conninfo:
        parser.error('use keyword/value conninfo and keep passwords out of the command line')
    exercise(args.conninfo)
