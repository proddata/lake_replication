#!/usr/bin/env python3
"""Private exact coverage check with bounded pages and no full-copy witness."""
import argparse
from contextlib import ExitStack
import json
import uuid

from native_snapshot_chunks import KEYS, read_chunk, sql_key, sql_literal
from native_snapshot_exporter import export_snapshot, import_sql
from native_snapshot_keeper import session, setup, stage


def verified_row_count(source_page, staged_page):
    """Compare two trusted keyset cursors on stable views, through exhaustion."""
    after = None
    total = 0
    while True:
        source = source_page(after)
        staged = staged_page(after)
        if source != staged:
            raise ValueError('staged page differs from exported snapshot')
        if not source:
            return total
        last_key = source[-1]['id']
        if len(source) > 2 or (after is not None and last_key <= after):
            raise ValueError('invalid verification cursor')
        total += len(source)
        after = last_key


def verify(control, source_reader, schema, source, attempt):
    literal = sql_literal(attempt)
    # This private transaction owns the same fence as staging. A production
    # verifier would freeze staging first and use bounded resumable checks.
    control.query('BEGIN ISOLATION LEVEL READ COMMITTED')
    try:
        live, = control.query(f'SELECT {schema}.check_attempt({literal},1)')
        if live != 't':
            raise ValueError('snapshot attempt is no longer live')

        def staged_page(after):
            predicate = '' if after is None else f'AND id>{sql_key(after)}'
            row, = control.query(f'''SELECT coalesce(jsonb_agg(to_jsonb(page) ORDER BY id),'[]'::jsonb)
                FROM (SELECT id,note FROM {schema}.staged WHERE attempt={literal}
                      {predicate} ORDER BY id LIMIT 2) page''')
            return json.loads(row)

        return verified_row_count(lambda after: read_chunk(source_reader, source, after), staged_page)
    finally:
        control.query('ROLLBACK')


def exercise(conninfo):
    psql = ['psql', '-XAtq', '-v', 'ON_ERROR_STOP=1']
    ordinary = psql + ['--dbname', conninfo + ' replication=false']
    name = 'native_coverage_' + uuid.uuid4().hex[:12]
    replication = psql + ['--dbname', conninfo + f' replication=database application_name={name}']
    source, retained, temporary = name + '.source_rows', name + '_retained', name + '_export'
    attempt = uuid.uuid4().hex
    literal = sql_literal(attempt)
    slot_state = f'''SELECT jsonb_build_array(restart_lsn,confirmed_flush_lsn,active,temporary,invalidation_reason)
        FROM pg_replication_slots WHERE slot_name='{retained}' '''
    with ExitStack() as outer:
        control = session(outer, ordinary)
        try:
            setup(control, name, source)
            control.query(f"SELECT pg_create_logical_replication_slot('{retained}','pgoutput')")
            before, = control.query(slot_state)
            with ExitStack() as connections:
                guard = session(connections, ordinary)
                exporter = session(connections, replication)
                guard.query(f'BEGIN READ ONLY; LOCK TABLE {source} IN ACCESS SHARE MODE')
                guard_pid, = guard.query('SELECT pg_backend_pid()')
                position, snapshot = export_snapshot(exporter, temporary)
                exporter_pid, = control.query(f'''SELECT pid FROM pg_stat_activity
                    WHERE application_name='{name}' AND backend_type='walsender' AND datname=current_database()''')
                control.query(f'''SELECT {name}.register_attempt({literal},1,{int(guard_pid)},
                    {int(exporter_pid)},'{source}'::regclass,'{snapshot}','{position}','{retained}','{temporary}')''')
                control.query(f"UPDATE {source} SET note='later'; INSERT INTO {source} VALUES (8,'later')")
                copy = session(connections, ordinary)
                check = session(connections, ordinary)
                copy.query(import_sql(snapshot))
                check.query(import_sql(snapshot))

                first = read_chunk(copy, source, None)
                second = read_chunk(copy, source, KEYS[1])
                assert stage(control, name, attempt, 1, 0, None, first)
                assert stage(control, name, attempt, 1, 1, KEYS[1], second)
                assert stage(control, name, attempt, 1, 2, KEYS[-1], [])
                assert verify(control, check, name, source, attempt) == len(KEYS)

                mutations = (
                    f'DELETE FROM {name}.staged WHERE id=4',
                    f'UPDATE {name}.staged SET id=5 WHERE id=4',
                    f"UPDATE {name}.staged SET note='wrong' WHERE id=4",
                    f"INSERT INTO {name}.staged VALUES ({literal},8,'extra')",
                )
                for mutation in mutations:
                    control.query(mutation)
                    try:
                        verify(control, check, name, source, attempt)
                    except ValueError as error:
                        assert str(error) == 'staged page differs from exported snapshot'
                    else:
                        raise AssertionError('invalid staged coverage was accepted')
                    control.query(f'''DELETE FROM {name}.staged WHERE id IN (4,5,8);
                        INSERT INTO {name}.staged VALUES ({literal},4,'original')''')

                assert control.query(slot_state) == [before]
                assert control.query(f"SELECT to_regclass('{name}.mirror') IS NULL") == ['t']
        finally:
            control.query(f'''DROP SCHEMA IF EXISTS {name} CASCADE;
                SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name='{retained}' ''')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('conninfo', help='keyword/value libpq connection string for a disposable PostgreSQL 18 primary')
    args = parser.parse_args()
    if args.conninfo.startswith(('postgresql://', 'postgres://')) or '=' not in args.conninfo:
        parser.error('use keyword/value conninfo and keep passwords out of the command line')
    exercise(args.conninfo)
    print('Bounded independent snapshot page verification checks passed')
