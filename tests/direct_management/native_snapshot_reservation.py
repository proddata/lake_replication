#!/usr/bin/env python3
"""Run native snapshot reservation checks against an empty PostgreSQL database."""
import argparse
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'tests/push_capture'))
from native_snapshot_exporter import Session, export_snapshot, import_sql


def exercise(psql, replication):
    setup = '''
        BEGIN;
        CREATE SCHEMA lake_replication;
        CREATE ROLE lake_replication_admin;
        CREATE TABLE lake_replication.native_registration (
            subscription_id bigint PRIMARY KEY, slot_state text, database_oid oid,
            worker_oid oid, publication_oid oid, publication name, source_tables oid[]
        );
        CREATE TABLE lake_replication.source_connections (subscription_id bigint PRIMARY KEY,source_user text);
        INSERT INTO lake_replication.source_connections VALUES (1,session_user);
        CREATE FUNCTION lake_replication.assert_native_worker(bigint,bigint) RETURNS void
            LANGUAGE plpgsql AS 'BEGIN RETURN; END;';
        CREATE FUNCTION lake_replication.native_receipt(bigint) RETURNS SETOF bigint
            LANGUAGE sql AS 'SELECT 1::bigint WHERE false';
        CREATE TABLE public.native_copy_fixture (id bigint PRIMARY KEY);
        CREATE PUBLICATION native_copy_fixture_pub FOR TABLE public.native_copy_fixture;
        INSERT INTO lake_replication.native_registration
            SELECT 1,'ready',(SELECT oid FROM pg_database WHERE datname=current_database()),
                session_user::regrole::oid,oid,pubname,ARRAY['public.native_copy_fixture'::regclass::oid]
            FROM pg_publication WHERE pubname='native_copy_fixture_pub';
    '''
    snapshot_sql = (ROOT / 'extensions/lake_replication/native-snapshot.sql').read_text()
    subprocess.run(psql, input='\n'.join((setup, snapshot_sql, 'COMMIT;', '')), check=True, text=True)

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
