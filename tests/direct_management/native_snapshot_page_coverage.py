#!/usr/bin/env python3
"""Exercise resumable exact comparison of an exported snapshot and a sealed stage."""
import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import subprocess
import uuid

from native_snapshot_activation import reject_activation
from native_snapshot_chunks import KEYS, read_chunk, sql_key, sql_literal
from native_snapshot_exporter import export_snapshot, import_sql
from native_snapshot_keeper import session, setup, stage


def verification_sql(schema):
    return Path(__file__).with_suffix('.sql').read_text().replace('__copy__', schema)


def verification_boundary(control, schema, attempt):
    literal = sql_literal(attempt)
    result, = control.query(f'''SELECT jsonb_build_array(s.verified_chunks,s.verified_key,s.final_chunk_count,
                                                s.stage_oid::bigint,k.snapshot_name)
        FROM {schema}.sealed_stage s JOIN {schema}.keeper k USING (attempt)
        WHERE attempt={literal}''')
    return json.loads(result)


def verify_page_statement(schema, attempt, generation, chunk, after, rows):
    payload = sql_literal(json.dumps(rows, separators=(',', ':')))
    return f'''SELECT {schema}.verify_page({sql_literal(attempt)},{generation},
        {chunk},{sql_key(after)},{payload}::jsonb)'''


def verify_remaining(control, source_reader, schema, source, attempt, generation):
    chunk, after, final_chunks, _, snapshot = verification_boundary(control, schema, attempt)
    source_reader.query(import_sql(snapshot))
    try:
        while chunk < final_chunks:
            rows = read_chunk(source_reader, source, after)
            statement = verify_page_statement(schema, attempt, generation, chunk, after, rows)
            if control.query(statement) != ['t']:
                raise ValueError('snapshot attempt is no longer live')
            if rows:
                after = rows[-1]['id']
            chunk += 1
    finally:
        source_reader.query('ROLLBACK')


def exercise(conninfo):
    psql = ['psql', '-XAtq', '-v', 'ON_ERROR_STOP=1']
    ordinary = psql + ['--dbname', conninfo + ' replication=false']
    name = 'native_coverage_' + uuid.uuid4().hex[:12]
    replication = psql + ['--dbname', conninfo + f' replication=database application_name={name}']
    source, retained, temporary = name + '.source_rows', name + '_retained', name + '_export'
    target = name + '.copy_rows'
    attempt = uuid.uuid4().hex
    literal = sql_literal(attempt)
    slot_state = f'''SELECT jsonb_build_array(restart_lsn,confirmed_flush_lsn,active,temporary,invalidation_reason)
        FROM pg_replication_slots WHERE slot_name='{retained}' '''
    with ExitStack() as outer:
        control = session(outer, ordinary)
        try:
            setup(control, name, source)
            control.query(verification_sql(name))
            control.query(f'CREATE TABLE {target} (id bigint NOT NULL,note text NOT NULL)')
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
                copy.query(import_sql(snapshot))
                boundaries = (None, KEYS[1], KEYS[-1])
                for chunk, after in enumerate(boundaries):
                    assert stage(control, name, attempt, 1, chunk, after, read_chunk(copy, source, after))
                copy.query('ROLLBACK')
                control.query(f'INSERT INTO {target} SELECT id,note FROM {name}.staged WHERE attempt={literal}')
                seal = f"SELECT {name}.seal_stage({literal},1,'{target}'::regclass)"

                check = session(connections, ordinary)
                check.query(import_sql(snapshot))
                statements = [verify_page_statement(name, attempt, 1, chunk, after, read_chunk(check, source, after))
                              for chunk, after in enumerate(boundaries)]
                check.query('ROLLBACK')
                data_error = 'staged page differs from exported snapshot'
                receipt_error = 'snapshot receipt chain differs from verified pages'
                faults = (
                    (f'DELETE FROM {target} WHERE id=4', 1, data_error),
                    (f'UPDATE {target} SET id=5 WHERE id=4', 1, data_error),
                    (f"UPDATE {target} SET note='wrong' WHERE id=4", 1, data_error),
                    (f"INSERT INTO {target} VALUES ({sql_key(KEYS[-1])},'original')", 1, data_error),
                    (f"INSERT INTO {target} VALUES (8,'extra')", 1, data_error),
                    (f"INSERT INTO {target} VALUES (9,'extra'); DELETE FROM {target} WHERE id=4", 1, data_error),
                    (f'DELETE FROM {name}.receipts WHERE chunk=1', 1, receipt_error),
                    (f'UPDATE {name}.receipts SET after_key=-8 WHERE chunk=1', 1, receipt_error),
                    (f'UPDATE {name}.receipts SET encoded_bytes=3 WHERE chunk=1', 1, receipt_error),
                    (f'UPDATE {name}.receipts SET terminal=true WHERE chunk=1', 1, receipt_error),
                    (f'INSERT INTO {name}.receipts VALUES ({literal},3,0,NULL,0,2,true)', 2, receipt_error),
                )
                for mutation, failing_chunk, message in faults:
                    control.query('BEGIN')
                    control.query(mutation)
                    assert control.query(seal) == ['t']
                    for statement in statements[:failing_chunk]:
                        assert control.query(statement) == ['t']
                    reject_activation(control, statements[failing_chunk], message)
                    control.query('ROLLBACK')

                assert control.query(seal) == ['t']
                for write in (f"UPDATE {target} SET note='corrupt'", f'DELETE FROM {name}.receipts'):
                    control.query(f'''DO $test$ BEGIN
                        {write};
                        RAISE EXCEPTION 'unexpected write to sealed snapshot';
                    EXCEPTION WHEN object_not_in_prerequisite_state THEN NULL;
                    END $test$''')

                control.query('BEGIN')
                assert control.query(statements[0]) == ['t']
                control.query('ROLLBACK')
                assert verification_boundary(control, name, attempt)[:3] == [0, None, 3]
                assert control.query(f'SELECT count(*) FROM {name}.verification_receipts') == ['0']

                # Reconcile the exact committed page on a new connection after
                # discarding the first verification transaction's response.
                sql = f'BEGIN; SET LOCAL synchronous_commit=on; {statements[0]}; COMMIT;'
                subprocess.run(ordinary, input=sql, stdout=subprocess.DEVNULL, check=True, text=True, timeout=15)
                fresh = session(connections, ordinary)
                chunk, after, final_chunks, stage_oid, original_snapshot = verification_boundary(fresh, name, attempt)
                assert (chunk, after, final_chunks, original_snapshot) == (1, KEYS[1], 3, snapshot)
                assert fresh.query(f'''SELECT stage_oid={stage_oid} AND after_key IS NULL AND last_key={sql_key(after)}
                           AND row_count=2 AND encoded_bytes=(SELECT encoded_bytes FROM {name}.receipts WHERE chunk=0)
                           AND NOT terminal
                    FROM {name}.verification_receipts WHERE attempt={literal} AND chunk=0''') == ['t']
                reject_activation(fresh, statements[0], 'snapshot verification boundary changed')

                fresh.query('BEGIN')
                fresh.query(f'ALTER TABLE {target} RENAME TO replaced; CREATE TABLE {target} (LIKE {name}.replaced)')
                reject_activation(fresh, statements[1], 'snapshot stage identity changed')
                fresh.query('ROLLBACK')
                replacement = session(connections, ordinary)
                verify_remaining(fresh, replacement, name, source, attempt, 1)
                assert verification_boundary(fresh, name, attempt)[:3] == [3, KEYS[-1], 3]
                assert fresh.query(f'''SELECT verified_rows=4 AND verified_bytes=
                    (SELECT sum(encoded_bytes) FROM {name}.receipts)
                    FROM {name}.sealed_stage WHERE attempt={literal}''') == ['t']
                reject_activation(fresh, statements[2], 'snapshot verification boundary changed')
                fresh.query(f'SELECT pg_terminate_backend({int(exporter_pid)},5000)')
                assert fresh.query(statements[2]) == ['f']
                assert fresh.query(f'SELECT invalidated FROM {name}.keeper') == ['exporter']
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
    print('Bounded resumable snapshot verification checks passed')
