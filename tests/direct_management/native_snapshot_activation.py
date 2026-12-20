#!/usr/bin/env python3
"""Check atomic activation of a bounded private snapshot and its receipt."""
import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import subprocess
import uuid

from native_snapshot_chunks import KEYS, read_chunk, sql_literal
from native_snapshot_exporter import export_snapshot, import_sql
from native_snapshot_keeper import session, setup, stage


def snapshot_witness(reader, source):
    row, = reader.query(f'''SELECT coalesce(jsonb_agg(to_jsonb(bounded) ORDER BY id),'[]'::jsonb)
        FROM (SELECT id,note FROM {source} ORDER BY id LIMIT 33) bounded''')
    if len(row.encode()) > 16384 or len(json.loads(row)) > 32:
        raise RuntimeError('snapshot witness exceeds the private fixture budget')
    return row


def reject_activation(control, statement, message):
    control.query(f'''DO $test$ BEGIN
        PERFORM {statement.removeprefix('SELECT ')};
        RAISE EXCEPTION 'unexpected snapshot activation';
    EXCEPTION WHEN object_not_in_prerequisite_state THEN
        IF SQLERRM <> {sql_literal(message)} THEN RAISE; END IF;
    END $test$''')


def exercise(connection):
    psql = ['psql', '-XAtq', '-v', 'ON_ERROR_STOP=1']
    ordinary = psql + ['--dbname', connection + ' replication=false']
    schema = 'native_activate_' + uuid.uuid4().hex[:12]
    replication = psql + ['--dbname', connection + f' replication=database application_name={schema}']
    source, retained, temporary = schema + '.source_rows', schema + '_retained', schema + '_export'
    attempt, generation = uuid.uuid4().hex, 1
    literal = sql_literal(attempt)
    slot_state = f'''SELECT jsonb_build_array(restart_lsn,confirmed_flush_lsn,active,temporary,invalidation_reason)
        FROM pg_replication_slots WHERE slot_name='{retained}' '''
    invisible = f'''SELECT to_regclass('{schema}.mirror') IS NULL
        AND NOT EXISTS (SELECT FROM {schema}.activation)'''
    activate = f'SELECT {schema}.activate_heap({literal},{generation})'

    with ExitStack() as outer:
        control = session(outer, ordinary)
        try:
            setup(control, schema, source)
            control.query(Path(__file__).with_suffix('.sql').read_text().replace('__copy__', schema))
            control.query(f"SELECT pg_create_logical_replication_slot('{retained}','pgoutput')")
            before, = control.query(slot_state)
            with ExitStack() as connections:
                guard = session(connections, ordinary)
                exporter = session(connections, replication)
                guard.query(f'BEGIN READ ONLY; LOCK TABLE {source} IN ACCESS SHARE MODE')
                guard_pid, = guard.query('SELECT pg_backend_pid()')
                position, snapshot = export_snapshot(exporter, temporary)
                exporter_pid, = control.query(f'''SELECT pid FROM pg_stat_activity
                    WHERE application_name='{schema}' AND backend_type='walsender' AND datname=current_database()''')
                control.query(f'''SELECT {schema}.register_attempt({literal},{generation},
                    {int(guard_pid)},{int(exporter_pid)},'{source}'::regclass,'{snapshot}','{position}',
                    '{retained}','{temporary}')''')
                control.query(f"UPDATE {source} SET note='later'; INSERT INTO {source} VALUES (8,'later')")

                witness_reader = session(connections, ordinary)
                witness_reader.query(import_sql(snapshot))
                witness = snapshot_witness(witness_reader, source)
                assert json.loads(witness) == [{'id': key, 'note': 'original'} for key in KEYS]
                witness_reader.query('ROLLBACK')
                control.query(f'INSERT INTO {schema}.witness VALUES ({literal},{sql_literal(witness)}::jsonb)')

                copy = session(connections, ordinary)
                copy.query(import_sql(snapshot))
                assert stage(control, schema, attempt, generation, 0, None, read_chunk(copy, source, None))
                reject_activation(control, activate, 'snapshot receipts are incomplete')

                # A perfectly contiguous terminal receipt can still omit source rows.
                control.query('BEGIN')
                assert stage(control, schema, attempt, generation, 1, KEYS[1], [])
                reject_activation(control, activate, 'staged contents do not match the snapshot witness')
                control.query('ROLLBACK')
                assert control.query(invisible) == ['t']

                assert stage(control, schema, attempt, generation, 1, KEYS[1], read_chunk(copy, source, KEYS[1]))
                assert stage(control, schema, attempt, generation, 2, KEYS[3], read_chunk(copy, source, KEYS[3]))
                copy.query('ROLLBACK')

                control.query('BEGIN')
                control.query(f'UPDATE {schema}.receipts SET after_key=0 WHERE chunk=1')
                reject_activation(control, activate, 'snapshot receipts are not contiguous')
                control.query('ROLLBACK')

                control.query('BEGIN')
                control.query(f"UPDATE {schema}.staged SET note='wrong' WHERE id=4")
                reject_activation(control, activate, 'staged contents do not match the snapshot witness')
                control.query('ROLLBACK')

                observer = session(connections, ordinary)
                control.query('BEGIN')
                assert control.query(activate) == ['t']
                assert control.query(f'SELECT count(*) FROM {schema}.activation') == ['1']
                assert control.query(f'SELECT count(*) FROM {schema}.mirror') == ['4']
                assert observer.query(invisible) == ['t']
                control.query('ROLLBACK')
                assert observer.query(invisible) == ['t']

                # Discard the writer's response and reconcile from a fresh connection.
                transaction = f'BEGIN; SET LOCAL synchronous_commit=on; {activate}; COMMIT;'
                result = subprocess.run(ordinary, input=transaction, stdout=subprocess.DEVNULL,
                                        stderr=subprocess.PIPE, text=True, timeout=15)
                recovered = session(connections, ordinary)
                receipt = recovered.query(f'''SELECT jsonb_build_array(attempt,generation,consistent_lsn,row_count,chunk_count)
                    FROM {schema}.activation''')
                assert receipt and json.loads(receipt[0]) == [attempt, generation, position, 4, 3], result.stderr
                assert len(receipt) == 1
                assert recovered.query(f'SELECT id,note FROM {schema}.mirror ORDER BY id') == [
                    f'{key}|original' for key in KEYS]
                reject_activation(control, activate, 'snapshot already has an activation receipt')
                assert recovered.query(slot_state) == [before]
        finally:
            control.query(f'''DROP SCHEMA IF EXISTS {schema} CASCADE;
                SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name='{retained}' ''')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('conninfo', help='keyword/value libpq connection string for a disposable PostgreSQL 18 primary')
    args = parser.parse_args()
    if args.conninfo.startswith(('postgresql://', 'postgres://')) or '=' not in args.conninfo:
        parser.error('use keyword/value conninfo and keep passwords out of the command line')
    exercise(args.conninfo)
    print('Private snapshot activation coverage, atomic visibility, and reconciliation checks passed')
