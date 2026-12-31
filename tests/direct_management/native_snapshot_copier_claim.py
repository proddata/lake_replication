#!/usr/bin/env python3
"""Check authenticated copy attachment and handoff on one immutable snapshot."""
import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import uuid

from native_snapshot_chunks import KEYS, read_chunk, sql_key, sql_literal
from native_snapshot_exporter import export_snapshot, import_sql
from native_snapshot_keeper import session, setup


def call_stage(schema, attempt, epoch, chunk, after, rows, generation=1):
    payload = sql_literal(json.dumps(rows, separators=(',', ':')))
    return f'''SELECT {schema}.stage_claimed_chunk({sql_literal(attempt)},{generation},{epoch},
        {chunk},{sql_key(after)},{payload}::jsonb)'''


def refuse(connection, select, code):
    connection.query(f'''DO $test$ BEGIN
        PERFORM {select.removeprefix('SELECT ')};
        RAISE EXCEPTION 'unexpected authorization';
    EXCEPTION WHEN SQLSTATE '{code}' THEN NULL;
    END $test$''')


def exercise(conninfo):
    psql = ['psql', '-XAtq', '-v', 'ON_ERROR_STOP=1']
    ordinary = psql + ['--dbname', conninfo + ' replication=false']
    schema = 'native_claim_' + uuid.uuid4().hex[:12]
    roles = (schema + '_a', schema + '_b')
    source, retained, temporary = schema + '.source_rows', schema + '_retained', schema + '_export'
    replication = psql + ['--dbname', conninfo + f' replication=database application_name={schema}']
    attempt = uuid.uuid4().hex
    literal = sql_literal(attempt)
    slot_state = f'''SELECT jsonb_build_array(restart_lsn,confirmed_flush_lsn,active,temporary,invalidation_reason)
        FROM pg_replication_slots WHERE slot_name='{retained}' '''

    def copier(stack, role):
        copy = session(stack, psql + ['--dbname', conninfo + f' replication=false user={role}'])
        login, = copy.query('SELECT session_user')
        assert login == role
        copy.query("SET default_transaction_isolation='read committed'; SET synchronous_commit=on")
        return copy

    def attach(role, copy, previous):
        pid, = copy.query('SELECT pg_backend_pid()')
        return f"SELECT {schema}.attach_copier({literal},1,{previous},'{role}'::regrole,{int(pid)})"

    def boundary(copy, epoch):
        result, = copy.query(f'SELECT {schema}.copier_boundary({literal},1,{epoch})')
        return json.loads(result)

    with ExitStack() as outer:
        control = session(outer, ordinary)
        try:
            setup(control, schema, source)
            control.query(Path(__file__).with_suffix('.sql').read_text().replace('__copy__', schema))
            for role in roles:
                control.query(f'''CREATE ROLE {role} LOGIN;
                    GRANT USAGE ON SCHEMA {schema} TO {role};
                    GRANT SELECT ON {source} TO {role};
                    GRANT EXECUTE ON FUNCTION {schema}.copier_boundary(text,bigint,bigint),
                        {schema}.stage_claimed_chunk(text,bigint,bigint,int,bigint,jsonb) TO {role}''')
            control.query(f"SELECT pg_create_logical_replication_slot('{retained}','pgoutput')")
            before, = control.query(slot_state)
            with ExitStack() as children:
                guard = session(children, ordinary)
                exporter = session(children, replication)
                guard.query(f'BEGIN READ ONLY; LOCK TABLE {source} IN ACCESS SHARE MODE')
                guard_pid, = guard.query('SELECT pg_backend_pid()')
                position, snapshot = export_snapshot(exporter, temporary)
                exporter_pid, = control.query(f'''SELECT pid FROM pg_stat_activity
                    WHERE application_name='{schema}' AND backend_type='walsender' AND datname=current_database()''')
                control.query(f'''SELECT {schema}.register_attempt({literal},1,{int(guard_pid)},
                    {int(exporter_pid)},'{source}'::regclass,'{snapshot}','{position}','{retained}','{temporary}')''')

                first = copier(children, roles[0])
                same_login = copier(children, roles[0])
                first_reader = copier(children, roles[0])
                replacement = copier(children, roles[1])
                replacement_reader = copier(children, roles[1])
                refuse(control, attach(roles[0], replacement, 'NULL'), '42501')
                assert control.query(attach(roles[0], first, 'NULL')) == ['1']
                first_boundary = f'SELECT {schema}.copier_boundary({literal},1,1)'
                refuse(same_login, first_boundary, '42501')
                refuse(replacement, first_boundary, '42501')
                refuse(first, f"SELECT {schema}.copier_boundary('wrong-attempt',1,1)", '42501')
                refuse(first, f'SELECT {schema}.copier_boundary({literal},2,1)', '42501')
                refuse(first, f'SELECT count(*) FROM {schema}.staged', '42501')
                refuse(first, attach(roles[0], first, '1'), '42501')

                chunk, after, complete, export_name = boundary(first, 1)
                assert (chunk, after, complete, export_name) == (0, None, False, snapshot)
                first_reader.query(import_sql(export_name))
                rows = read_chunk(first_reader, source, after)
                first_reader.query('ROLLBACK')
                statement = call_stage(schema, attempt, 1, chunk, after, rows)
                first.query('BEGIN ISOLATION LEVEL READ COMMITTED')
                assert first.query(statement) == ['t']
                assert control.query(f'SELECT count(*) FROM {schema}.receipts') == ['0']
                control.query("SET lock_timeout='100ms'")
                refuse(control, attach(roles[1], replacement, '1'), '55P03')
                control.query('RESET lock_timeout')
                first.query('ROLLBACK')
                assert control.query(f'SELECT count(*) FROM {schema}.staged') == ['0']
                assert boundary(first, 1) == [0, None, False, snapshot]
                assert first.query(statement) == ['t']

                control.query(f"UPDATE {source} SET note='changed'; INSERT INTO {source} VALUES (8,'new')")
                assert control.query(attach(roles[1], replacement, '1')) == ['2']
                refuse(control, attach(roles[0], first, '1'), '55000')
                refuse(first, first_boundary, '42501')
                refuse(first, f'SELECT {schema}.copier_boundary({literal},1,2)', '42501')
                refuse(replacement, first_boundary, '42501')
                refuse(first, statement, '42501')

                chunk, after, complete, export_name = boundary(replacement, 2)
                assert (chunk, after, complete, export_name) == (1, KEYS[1], False, snapshot)
                replacement_reader.query(import_sql(export_name))
                rows = read_chunk(replacement_reader, source, after)
                assert rows == [{'id': key, 'note': 'original'} for key in KEYS[2:]]
                assert replacement.query(call_stage(schema, attempt, 2, chunk, after, rows)) == ['t']
                chunk, after, complete, export_name = boundary(replacement, 2)
                assert (chunk, after, complete, export_name) == (2, KEYS[-1], False, snapshot)
                terminal = read_chunk(replacement_reader, source, after)
                assert terminal == []
                assert replacement.query(call_stage(schema, attempt, 2, chunk, after, terminal)) == ['t']
                replacement_reader.query('ROLLBACK')
                assert boundary(replacement, 2) == [3, KEYS[-1], True, snapshot]
                assert control.query(f'SELECT id,note FROM {schema}.staged ORDER BY id') == [
                    f'{key}|original' for key in KEYS]
                assert control.query(f'SELECT count(*) FROM {schema}.receipts') == ['3']
                assert control.query(slot_state) == [before]

                control.query(f'''BEGIN;
                    DELETE FROM {schema}.keeper WHERE attempt={literal};
                    DELETE FROM {schema}.progress WHERE attempt={literal};
                    DELETE FROM {schema}.staged WHERE attempt={literal};
                    DELETE FROM {schema}.receipts WHERE attempt={literal};
                    COMMIT''')
                assert control.query(f'''SELECT NOT EXISTS (SELECT FROM {schema}.copier_claim)
                    AND NOT EXISTS (SELECT FROM {schema}.progress)
                    AND NOT EXISTS (SELECT FROM {schema}.staged)
                    AND NOT EXISTS (SELECT FROM {schema}.receipts)''') == ['t']
                refuse(replacement, f'SELECT {schema}.copier_boundary({literal},1,2)', '42501')
                assert control.query(slot_state) == [before]
        finally:
            control.query(f'''DROP SCHEMA IF EXISTS {schema} CASCADE;
                SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name='{retained}';
                DROP ROLE IF EXISTS {roles[0]},{roles[1]}''')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('conninfo', help='keyword/value libpq connection string for a disposable PostgreSQL 18 primary')
    args = parser.parse_args()
    if args.conninfo.startswith(('postgresql://', 'postgres://')) or '=' not in args.conninfo:
        parser.error('use keyword/value conninfo and keep passwords out of the command line')
    exercise(args.conninfo)
    print('Authenticated snapshot copier replacement and cleanup checks passed')
