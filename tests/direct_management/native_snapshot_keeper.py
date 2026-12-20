#!/usr/bin/env python3
"""Run a private snapshot keeper with independently killable copier processes."""
import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import select
import subprocess
import sys
import uuid

from native_snapshot_chunks import KEYS, read_chunk, sql_key, sql_literal
from native_snapshot_exporter import Session, export_snapshot, import_sql


def session(stack, args):
    connection = Session(args)
    stack.callback(connection.close)
    return connection


def copier():
    ordinary, snapshot, source, after = json.loads(sys.stdin.readline())
    with ExitStack() as stack:
        reader = session(stack, ordinary)
        reader.query(import_sql(snapshot))
        print(json.dumps(read_chunk(reader, source, after)), flush=True)
        sys.stdin.readline()


def stop_copier(process):
    if process.poll() is None:
        process.kill()
    process.communicate(timeout=10)


def start_copier(stack, ordinary, snapshot, source, after):
    process = subprocess.Popen([sys.executable, '-B', __file__, '--copier'],
                               stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    stack.callback(stop_copier, process)
    print(json.dumps((ordinary, snapshot, source, after)), file=process.stdin, flush=True)
    if not select.select([process.stdout], [], [], 20)[0]:
        raise RuntimeError('copier did not return its page')
    line = process.stdout.readline()
    if not line:
        raise RuntimeError('copier exited before returning its page')
    return process, json.loads(line)


def setup(control, schema, source):
    chunk_sql = Path(__file__).with_name('native_snapshot_chunks.sql').read_text().replace('__copy__', schema)
    keeper_sql = Path(__file__).with_suffix('.sql').read_text().replace('__copy__', schema)
    keys = ','.join(sql_key(key) for key in KEYS)
    control.query(f'''SET default_transaction_isolation='read committed'; SET synchronous_commit=on;
        CREATE SCHEMA {schema}; REVOKE ALL ON SCHEMA {schema} FROM PUBLIC;
        CREATE TABLE {source} (id bigint PRIMARY KEY,note text NOT NULL);
        INSERT INTO {source} SELECT id,'original' FROM unnest(ARRAY[{keys}]) ids(id);
        {chunk_sql}
        {keeper_sql}''')


def boundary(control, schema, attempt):
    result, = control.query(f'''SELECT jsonb_build_array(p.next_chunk,p.after_key,p.complete,k.snapshot_name)
        FROM {schema}.progress p JOIN {schema}.keeper k USING(attempt)
        WHERE p.attempt={sql_literal(attempt)} AND k.invalidated IS NULL''')
    return json.loads(result)


def stage(control, schema, attempt, generation, chunk, after, rows):
    payload = sql_literal(json.dumps(rows, separators=(',', ':')))
    result, = control.query(f'''SELECT {schema}.stage_kept_chunk({sql_literal(attempt)},{generation},
        {chunk},{sql_key(after)},{payload}::jsonb)''')
    return result == 't'


def exercise(connection, fault):
    psql = ['psql', '-XAtq', '-v', 'ON_ERROR_STOP=1']
    ordinary = psql + ['--dbname', connection + ' replication=false']
    schema = 'native_keeper_' + uuid.uuid4().hex[:12]
    replication = psql + ['--dbname', connection + f' replication=database application_name={schema}']
    source, retained, temporary = schema + '.source_rows', schema + '_retained', schema + '_export'
    slot_state = f'''SELECT jsonb_build_array(restart_lsn,confirmed_flush_lsn,active,temporary,invalidation_reason)
        FROM pg_replication_slots WHERE slot_name='{retained}' '''
    attempt, generation = uuid.uuid4().hex, 1
    with ExitStack() as outer:
        control = session(outer, ordinary)
        try:
            setup(control, schema, source)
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
                control.query(f'''SELECT {schema}.register_attempt({sql_literal(attempt)},{generation},
                    {int(guard_pid)},{int(exporter_pid)},'{source}'::regclass,'{snapshot}','{position}',
                    '{retained}','{temporary}')''')

                chunk, after, complete, saved_snapshot = boundary(control, schema, attempt)
                assert (chunk, after, complete, saved_snapshot) == (0, None, False, snapshot)
                first, rows = start_copier(children, ordinary, saved_snapshot, source, after)
                assert rows == [{'id': key, 'note': 'original'} for key in KEYS[:2]]
                assert not stage(control, schema, attempt, generation + 1, chunk, after, rows)
                assert boundary(control, schema, attempt) == [0, None, False, snapshot]
                assert stage(control, schema, attempt, generation, chunk, after, rows)
                assert boundary(control, schema, attempt) == [1, KEYS[1], False, snapshot]
                first.kill()
                first.wait(timeout=10)

                control.query(f"UPDATE {source} SET note='new'; INSERT INTO {source} VALUES (8,'new')")
                checkpoint = session(children, ordinary)
                chunk, after, complete, saved_snapshot = boundary(checkpoint, schema, attempt)
                assert not complete and saved_snapshot == snapshot
                replacement, replacement_rows = start_copier(children, ordinary, saved_snapshot, source, after)
                assert replacement_rows == [{'id': key, 'note': 'original'} for key in KEYS[2:]]
                assert stage(control, schema, attempt, generation, chunk, after, replacement_rows)
                assert boundary(control, schema, attempt) == [2, KEYS[3], False, snapshot]
                print(file=replacement.stdin, flush=True)
                assert replacement.wait(timeout=10) == 0

                chunk, after, complete, saved_snapshot = boundary(control, schema, attempt)
                assert not complete and saved_snapshot == snapshot
                _, terminal = start_copier(children, ordinary, saved_snapshot, source, after)
                assert terminal == []
                if fault == 'generation':
                    control.query(f'UPDATE {schema}.keeper SET current_generation={generation + 1}')
                elif fault == 'guard':
                    assert control.query(f'SELECT pg_terminate_backend({int(guard_pid)},5000)') == ['t']
                else:
                    assert control.query(f'SELECT pg_terminate_backend({int(exporter_pid)},5000)') == ['t']

                assert not stage(control, schema, attempt, generation, chunk, after, terminal)
                assert control.query(f'SELECT invalidated FROM {schema}.keeper') == [fault]
                assert not stage(control, schema, attempt, generation, chunk, after, terminal)
                assert control.query(f'''SELECT (SELECT count(*) FROM {schema}.receipts)=2
                    AND (SELECT next_chunk=2 AND NOT complete FROM {schema}.progress WHERE id)
                    AND to_regclass('{schema}.mirror') IS NULL''') == ['t']
                assert control.query(f'SELECT id,note FROM {schema}.staged ORDER BY id') == [
                    f'{key}|original' for key in KEYS]
                assert control.query(slot_state) == [before]
        finally:
            control.query(f'''DROP SCHEMA IF EXISTS {schema} CASCADE;
                SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name='{retained}' ''')


if __name__ == '__main__':
    if sys.argv[1:] == ['--copier']:
        copier()
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument('conninfo', help='keyword/value libpq connection string for a disposable PostgreSQL 18 primary')
        args = parser.parse_args()
        if args.conninfo.startswith(('postgresql://', 'postgres://')) or '=' not in args.conninfo:
            parser.error('use keyword/value conninfo and keep passwords out of the command line')
        for fault in ('generation', 'guard', 'exporter'):
            exercise(args.conninfo, fault)
            print(f'Private snapshot keeper rejects {fault} loss')
