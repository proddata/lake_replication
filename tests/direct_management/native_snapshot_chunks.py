#!/usr/bin/env python3
"""Exercise private bigint keyset staging against one exported snapshot."""
import argparse
import json
from pathlib import Path
import subprocess
import uuid

from native_snapshot_exporter import Session, export_snapshot, import_sql


KEYS = (-9223372036854775808, -7, 4, 9223372036854775807)
ATTEMPT = 'first-copy'


def sql_literal(value):
    escaped = value.replace(chr(92), chr(92) * 2).replace("'", "''")
    return "E'" + escaped + "'"


def sql_key(value):
    return 'NULL' if value is None else f"'{value}'::bigint"


def read_chunk(copy, source, after):
    where = '' if after is None else f'WHERE id>{sql_key(after)}'
    rows, = copy.query(f'''SELECT coalesce(jsonb_agg(to_jsonb(page) ORDER BY id),'[]'::jsonb)
        FROM (SELECT id,note FROM {source} {where} ORDER BY id LIMIT 2) page''')
    return json.loads(rows)


def call_stage(schema, attempt, chunk, after, rows):
    payload = sql_literal(json.dumps(rows, separators=(',', ':')))
    return f'SELECT {schema}.stage_chunk({sql_literal(attempt)},{chunk},{sql_key(after)},{payload}::jsonb)'


def receipt(control, schema, chunk):
    rows = control.query(f'''SELECT jsonb_build_array(after_key,last_key,row_count,terminal)
        FROM {schema}.receipts WHERE attempt='{ATTEMPT}' AND chunk={chunk}''')
    if not rows:
        return None
    row, = rows
    return json.loads(row)


def expect_stage_rejection(control, statement, condition):
    control.query(f'''DO $guard$ BEGIN
        PERFORM {statement.removeprefix('SELECT ')};
        RAISE EXCEPTION 'unexpected snapshot chunk acceptance';
    EXCEPTION WHEN {condition} THEN NULL;
    END $guard$''')


def exercise(connection):
    psql = ['psql', '-XAtq', '-v', 'ON_ERROR_STOP=1']
    ordinary = psql + ['--dbname', connection + ' replication=false']
    replication = psql + ['--dbname', connection + ' replication=database']
    schema = 'native_chunks_' + uuid.uuid4().hex[:12]
    source, retained = schema + '.source_rows', schema + '_retained'
    writer, reader = None, None
    control, guard, exporter = Session(ordinary), Session(ordinary), Session(replication)
    slot_state = f'''SELECT jsonb_build_array(restart_lsn,confirmed_flush_lsn,active,temporary,invalidation_reason)
        FROM pg_replication_slots WHERE slot_name='{retained}' '''
    try:
        control.query("SET default_transaction_isolation='read committed'; SET synchronous_commit=on")
        template = Path(__file__).with_suffix('.sql').read_text().replace('__copy__', schema)
        keys = ','.join(sql_key(key) for key in KEYS)
        control.query(f'''CREATE SCHEMA {schema}; REVOKE ALL ON SCHEMA {schema} FROM PUBLIC;
            CREATE TABLE {source} (id bigint PRIMARY KEY,note text NOT NULL);
            INSERT INTO {source} SELECT id,'epoch-one' FROM unnest(ARRAY[{keys}]) ids(id);
            {template}
            INSERT INTO {schema}.progress (id,attempt) VALUES (true,'{ATTEMPT}')''')
        control.query(f"SELECT pg_create_logical_replication_slot('{retained}','pgoutput')")
        before, = control.query(slot_state)
        guard.query(f'BEGIN READ ONLY; LOCK TABLE {source} IN ACCESS SHARE MODE')
        position, snapshot = export_snapshot(exporter, schema + '_export')
        assert control.query(f'''SELECT NOT active AND NOT temporary AND database=current_database()
            AND confirmed_flush_lsn <= '{position}'::pg_lsn AND restart_lsn <= '{position}'::pg_lsn
            FROM pg_replication_slots WHERE slot_name='{retained}' ''') == ['t']

        reader = Session(ordinary)
        reader.query(import_sql(snapshot))
        first = read_chunk(reader, source, None)
        assert [row['id'] for row in first] == list(KEYS[:2])
        rejected = call_stage(schema, 'obsolete', 0, None, first)
        expect_stage_rejection(control, rejected, 'object_not_in_prerequisite_state')
        oversized = call_stage(schema, ATTEMPT, 0, None, first + [{'id': 0, 'note': 'extra'}])
        expect_stage_rejection(control, oversized, 'invalid_parameter_value')
        stage = call_stage(schema, ATTEMPT, 0, None, first)
        expect_stage_rejection(reader, stage, 'active_sql_transaction')

        # Model a lost COMMIT result. Discard command results on the staging
        # connection and recover the outcome on a separate control connection.
        writer = subprocess.Popen(ordinary, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL,
                                  stderr=subprocess.PIPE, text=True)
        _, writer_error = writer.communicate(
            f'BEGIN ISOLATION LEVEL READ COMMITTED; SET LOCAL synchronous_commit=on; {stage}; COMMIT;\n',
            timeout=15)
        writer = None
        reader.close()
        reader = None

        control.query(f"UPDATE {source} SET note='epoch-two'; INSERT INTO {source} VALUES (8,'new')")
        recovered = Session(ordinary)
        try:
            committed = receipt(recovered, schema, 0)
            assert committed == [None, KEYS[1], 2, False], (committed, writer_error)
            position_row, = recovered.query(f'''SELECT jsonb_build_array(
                next_chunk,after_key,complete) FROM {schema}.progress WHERE id''')
            chunk, after, complete = json.loads(position_row)
            assert (chunk, after, complete) == (1, committed[1], False)
        finally:
            recovered.close()
        expect_stage_rejection(control, stage, 'object_not_in_prerequisite_state')
        stale = call_stage(schema, ATTEMPT, chunk, None, [])
        expect_stage_rejection(control, stale, 'object_not_in_prerequisite_state')
        assert control.query(f'SELECT count(*) FROM {schema}.staged') == ['2']
        assert receipt(control, schema, chunk) is None

        reader = Session(ordinary)
        reader.query(import_sql(snapshot))
        second = read_chunk(reader, source, after)
        assert [row['id'] for row in second] == list(KEYS[2:])
        assert [row['note'] for row in second] == ['epoch-one', 'epoch-one']
        out_of_range = call_stage(schema, ATTEMPT, chunk, after, first)
        expect_stage_rejection(control, out_of_range, 'invalid_parameter_value')
        second_stage = call_stage(schema, ATTEMPT, chunk, after, second)
        control.query(f'BEGIN; {second_stage}; ROLLBACK')
        assert receipt(control, schema, chunk) is None
        assert control.query(f'SELECT count(*) FROM {schema}.staged') == ['2']
        control.query(second_stage)
        durable_second = receipt(control, schema, chunk)
        assert durable_second == [after, KEYS[3], 2, False]

        after = durable_second[1]
        terminal = read_chunk(reader, source, after)
        assert terminal == []
        control.query(call_stage(schema, ATTEMPT, chunk + 1, after, terminal))
        assert receipt(control, schema, chunk + 1) == [after, None, 0, True]
        after_terminal = call_stage(schema, ATTEMPT, chunk + 2, after, [])
        expect_stage_rejection(control, after_terminal, 'object_not_in_prerequisite_state')
        reader.query('ROLLBACK')

        assert control.query(f'SELECT id,note FROM {schema}.staged ORDER BY id') == [
            f'{key}|epoch-one' for key in KEYS]
        assert control.query(f'''SELECT count(*)=3 AND to_regclass('{schema}.mirror') IS NULL
            FROM {schema}.receipts''') == ['t']
        assert control.query(f'''SELECT complete AND next_chunk=3 AND after_key={sql_key(after)}
            FROM {schema}.progress WHERE id''') == ['t']
        assert control.query(slot_state) == [before]
    finally:
        if writer is not None and writer.poll() is None:
            writer.kill()
            writer.communicate(timeout=5)
        if reader is not None:
            reader.close()
        exporter.close()
        guard.close()
        try:
            control.query(f'''DROP SCHEMA IF EXISTS {schema} CASCADE;
                SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name='{retained}' ''')
        finally:
            control.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('conninfo', help='keyword/value libpq connection string for a disposable PostgreSQL 18 primary')
    args = parser.parse_args()
    if args.conninfo.startswith(('postgresql://', 'postgres://')) or '=' not in args.conninfo:
        parser.error('use keyword/value conninfo and keep passwords out of the command line')
    exercise(args.conninfo)
    print('Native snapshot chunk and receipt checks passed')
