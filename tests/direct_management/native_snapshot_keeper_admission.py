#!/usr/bin/env python3
"""Check that copy admission belongs to the keeper and ends with reconciliation."""
import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import uuid

from native_snapshot_chunks import KEYS, read_chunk, sql_literal
from native_snapshot_copier_claim import call_stage
from native_snapshot_exporter import export_snapshot, import_sql
from native_snapshot_keeper import session, setup


def refuse(connection, statement, message=None, sqlstate='53000'):
    check_message = '' if message is None else f'IF SQLERRM <> {sql_literal(message)} THEN RAISE; END IF;'
    connection.query(f'''DO $test$ BEGIN
        PERFORM {statement.removeprefix('SELECT ')};
        RAISE EXCEPTION 'unexpected copy admission';
    EXCEPTION WHEN SQLSTATE '{sqlstate}' THEN
        NULL; {check_message}
    END $test$''')


def exercise(connection, fault):
    psql = ['psql', '-XAtq', '-v', 'ON_ERROR_STOP=1']
    ordinary = psql + ['--dbname', connection + ' replication=false']
    schema = 'native_admit_' + uuid.uuid4().hex[:12]
    role = schema + '_worker'
    source, retained = schema + '.source_rows', schema + '_retained'
    first_attempt, second_attempt = 'first', 'second'
    slot_state = f'''SELECT jsonb_build_array(restart_lsn,confirmed_flush_lsn,active,temporary,invalidation_reason)
        FROM pg_replication_slots WHERE slot_name='{retained}' '''
    charges = f'SELECT count(*),coalesce(sum(charge_bytes),0) FROM {schema}.admitted_attempt'
    reconcile = f"SELECT {schema}.reconcile_keeper('{first_attempt}',1)"

    def open_keeper(stack, controller, attempt, amount):
        label = f'{schema}_{attempt}'
        guard = session(stack, ordinary)
        exporter = session(stack, psql + ['--dbname', connection + f' replication=database application_name={label}'])
        guard.query(f'BEGIN READ ONLY; LOCK TABLE {source} IN ACCESS SHARE MODE')
        guard_pid, = guard.query('SELECT pg_backend_pid()')
        position, snapshot = export_snapshot(exporter, label)
        pid, = controller.query(f'''SELECT pid FROM pg_stat_activity
            WHERE application_name='{label}' AND backend_type='walsender' AND datname=current_database()''')
        admission = f'''SELECT {schema}.admit_keeper('{attempt}',1,{int(guard_pid)},{int(pid)},
            '{source}'::regclass,'{snapshot}','{position}','{retained}','{label}',{amount})'''
        return int(guard_pid), int(pid), snapshot, admission

    def open_copy(stack, controller, previous):
        copy = session(stack, psql + ['--dbname', connection + f' replication=false user={role}'])
        copy.query("SET default_transaction_isolation='read committed'; SET synchronous_commit=on")
        pid, = copy.query('SELECT pg_backend_pid()')
        previous = 'NULL' if previous is None else str(previous)
        epoch, = controller.query(f'''SELECT {schema}.attach_copier('{first_attempt}',1,
            {previous},'{role}'::regrole,{int(pid)})''')
        return copy, int(pid), int(epoch)

    def stage_next(copy, reader, epoch, snapshot):
        result, = copy.query(f"SELECT {schema}.copier_boundary('{first_attempt}',1,{epoch})")
        chunk, after, complete, saved_snapshot = json.loads(result)
        assert not complete and saved_snapshot == snapshot
        rows = read_chunk(reader, source, after)
        assert copy.query(call_stage(schema, first_attempt, epoch, chunk, after, rows)) == ['t']
        return rows

    with ExitStack() as outer:
        control = session(outer, ordinary)
        try:
            setup(control, schema, source)
            for template in ('native_snapshot_copier_claim.sql', 'native_snapshot_keeper_admission.sql'):
                control.query(Path(__file__).with_name(template).read_text().replace('__copy__', schema))
            control.query(f'''CREATE ROLE {role} LOGIN;
                GRANT USAGE ON SCHEMA {schema} TO {role};
                GRANT EXECUTE ON FUNCTION {schema}.copier_boundary(text,bigint,bigint),
                    {schema}.stage_claimed_chunk(text,bigint,bigint,int,bigint,jsonb) TO {role}''')
            control.query(f"SELECT pg_create_logical_replication_slot('{retained}','pgoutput')")
            before, = control.query(slot_state)
            with ExitStack() as active:
                guard_pid, exporter_pid, snapshot, admit = open_keeper(active, control, first_attempt, 48)
                _, _, _, contender = open_keeper(active, control, second_attempt, 32)
                competing = session(active, ordinary)
                competing.query("SET lock_timeout='100ms'; SET default_transaction_isolation='read committed'")
                control.query('BEGIN')
                control.query(admit)
                refuse(competing, contender, sqlstate='55P03')
                control.query('COMMIT')
                assert control.query(charges) == ['1|48']
                copy, pid, epoch = open_copy(active, control, None)
                reader = session(active, ordinary)
                reader.query(import_sql(snapshot))
                assert stage_next(copy, reader, epoch, snapshot) == [
                    {'id': key, 'note': 'original'} for key in KEYS[:2]]
                assert control.query(f'SELECT pg_terminate_backend({pid},5000)') == ['t']
                assert control.query(f"SELECT {schema}.reap_copier('{first_attempt}',1)") == ['t']
                assert control.query(f'SELECT pid,epoch FROM {schema}.copier_claim') == ['0|1']
                assert control.query(charges) == ['1|48']
                refuse(control, contender, 'active copy limit reached')
                control.query(f'UPDATE {schema}.admission_limits SET max_copies=2')
                refuse(control, contender, 'active copy byte limit reached')
                assert control.query(reconcile) == ['f']
                reader.query('ROLLBACK')

                replacement, _, epoch = open_copy(active, control, 1)
                assert epoch == 2
                control.query(f"UPDATE {source} SET note='later'; INSERT INTO {source} VALUES (8,'new')")
                reader.query(import_sql(snapshot))
                assert stage_next(replacement, reader, epoch, snapshot) == [
                    {'id': key, 'note': 'original'} for key in KEYS[2:]]
                assert stage_next(replacement, reader, epoch, snapshot) == []
                assert control.query(f'SELECT id,note FROM {schema}.staged ORDER BY id') == [
                    f'{key}|original' for key in KEYS]
                assert control.query(f'SELECT count(*) FROM {schema}.receipts') == ['3']

                if fault == 'exporter':
                    assert control.query(f'SELECT pg_terminate_backend({exporter_pid},5000)') == ['t']
                else:
                    control.query(f'UPDATE {schema}.keeper SET current_generation=2')
                assert replacement.query(call_stage(schema, first_attempt, epoch, 3, KEYS[-1], [])) == ['f']
                assert control.query(f'SELECT invalidated FROM {schema}.keeper') == [fault]
                assert control.query(charges) == ['1|48']
                refuse(control, contender, 'active copy byte limit reached')
                reader.query('ROLLBACK')
                assert control.query(reconcile) == ['f']
                assert control.query(f'SELECT pg_terminate_backend({guard_pid},5000)') == ['t']
                if fault == 'generation':
                    assert control.query(f'SELECT pg_terminate_backend({exporter_pid},5000)') == ['t']

                control.query('BEGIN')
                assert control.query(reconcile) == ['t']
                assert control.query(charges) == ['0|0']
                control.query('ROLLBACK')
                assert control.query(charges) == ['1|48']
                refuse(control, contender, 'active copy byte limit reached')
                assert control.query(reconcile) == ['t']
                assert control.query(f'''SELECT NOT EXISTS (SELECT FROM {schema}.staged)
                    AND NOT EXISTS (SELECT FROM {schema}.receipts)
                    AND NOT EXISTS (SELECT FROM {schema}.copier_claim)
                    AND NOT EXISTS (SELECT FROM {schema}.progress)''') == ['t']
                control.query(contender)
                assert control.query(f'SELECT attempt,charge_bytes FROM {schema}.admitted_attempt') == ['second|32']
                assert control.query(reconcile) == ['f']
                assert control.query(f'SELECT attempt,charge_bytes FROM {schema}.admitted_attempt') == ['second|32']
                assert control.query(slot_state) == [before]
        finally:
            control.query(f'''DROP SCHEMA IF EXISTS {schema} CASCADE;
                SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name='{retained}';
                DROP ROLE IF EXISTS {role}''')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('conninfo', help='keyword/value libpq connection string for a disposable PostgreSQL 18 primary')
    args = parser.parse_args()
    if args.conninfo.startswith(('postgresql://', 'postgres://')) or '=' not in args.conninfo:
        parser.error('use keyword/value conninfo and keep passwords out of the command line')
    for fault in ('exporter', 'generation'):
        exercise(args.conninfo, fault)
        print(f'Keeper admission and reconciliation passed after {fault} loss')
