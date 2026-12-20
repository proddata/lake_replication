#!/usr/bin/env python3
"""Exercise logical snapshot import across copier and exporter lifetimes."""
import argparse
from pathlib import Path
import re
import subprocess
import sys
import uuid

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'tests/push_capture'))
from session import Session


def export_snapshot(exporter, slot):
    row, = exporter.query(f"CREATE_REPLICATION_SLOT {slot} TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')")
    name, position, snapshot, plugin = row.split('|')
    if name != slot or plugin != 'pgoutput' or not re.fullmatch('[0-9A-F]+/[0-9A-F]+', position):
        raise RuntimeError(f'unexpected logical snapshot export result for {slot}')
    if position == '0/0' or not re.fullmatch('[0-9A-F]+-[0-9A-F]+-[0-9]+', snapshot):
        raise RuntimeError(f'logical slot {slot} did not return a usable snapshot')
    return position, snapshot


def import_sql(snapshot):
    return f"BEGIN ISOLATION LEVEL REPEATABLE READ; SET TRANSACTION SNAPSHOT '{snapshot}';"


def reject_lost_snapshot(psql, snapshot):
    result = subprocess.run(psql, input=import_sql(snapshot) + '\n', text=True,
                            capture_output=True, timeout=15)
    if result.returncode != 3 or '42704:' not in result.stderr:
        raise RuntimeError(f'lost snapshot import returned {result.returncode}: {result.stderr.strip()}')


def exercise(connection):
    # Use a keyword/value libpq string so the fixture can add an explicit
    # replication startup option. Keep credentials in .pgpass or the environment.
    psql = ['psql', '-XAtq', '-v', 'ON_ERROR_STOP=1', '-v', 'VERBOSITY=verbose']
    ordinary = psql + ['--dbname', connection + ' replication=false']
    name = 'native_export_' + uuid.uuid4().hex[:12]
    replication = psql + ['--dbname', connection + f' replication=database application_name={name}']
    retained, temporary = name + '_retained', name + '_temporary'
    source, staging = name + '.source_rows', name + '.private_chunks'
    slot_state = f'''SELECT json_build_array(restart_lsn,confirmed_flush_lsn,
        active,temporary,invalidation_reason)::text FROM pg_replication_slots WHERE slot_name='{retained}' '''
    observer = Session(ordinary)
    guard = Session(ordinary)
    exporter = Session(replication)
    first = Session(ordinary)
    replacement = None
    try:
        observer.query(f'''CREATE SCHEMA {name}; CREATE TABLE {source} (id integer PRIMARY KEY,note text);
            CREATE TABLE {staging} (id integer PRIMARY KEY,note text);
            INSERT INTO {source} VALUES (1,'original-one'),(2,'original-two')''')
        observer.query(f"SELECT pg_create_logical_replication_slot('{retained}','pgoutput')")
        before, = observer.query(slot_state)
        guard.query(f'BEGIN READ ONLY; LOCK TABLE {source} IN ACCESS SHARE MODE')
        position, snapshot = export_snapshot(exporter, temporary)
        assert observer.query(f'''SELECT r.restart_lsn <= '{position}'::pg_lsn
            AND r.confirmed_flush_lsn <= '{position}'::pg_lsn AND NOT r.active AND NOT r.temporary
            AND t.temporary AND r.database=current_database() AND t.database=r.database
            FROM pg_replication_slots r CROSS JOIN pg_replication_slots t
            WHERE r.slot_name='{retained}' AND t.slot_name='{temporary}' ''') == ['t']

        first.query(import_sql(snapshot))
        assert first.query(f'INSERT INTO {staging} SELECT * FROM {source} WHERE id=1 RETURNING note') == ['original-one']
        first.query('COMMIT')
        observer.query(f"UPDATE {source} SET note='new-two' WHERE id=2; INSERT INTO {source} VALUES (3,'new-three')")

        # Leave an incomplete chunk in the same copier. Terminating its backend
        # aborts that transaction while the independent exporter stays idle.
        first.query(import_sql(snapshot))
        assert first.query(f'INSERT INTO {staging} SELECT * FROM {source} WHERE id=2 RETURNING note') == ['original-two']
        first_pid, = first.query('SELECT pg_backend_pid()')
        assert observer.query(f'SELECT pg_terminate_backend({int(first_pid)},5000)') == ['t']
        assert observer.query(f'SELECT id FROM {staging} ORDER BY id') == ['1']

        replacement = Session(ordinary)
        replacement.query(import_sql(snapshot))
        assert replacement.query(f'SELECT id,note FROM {source} ORDER BY id') == ['1|original-one', '2|original-two']
        assert replacement.query(f'INSERT INTO {staging} SELECT * FROM {source} WHERE id>1 RETURNING note') == ['original-two']
        replacement.query('COMMIT')
        assert observer.query(f'SELECT id,note FROM {staging} ORDER BY id') == ['1|original-one', '2|original-two']

        replacement.query(import_sql(snapshot))
        exporter_pid, = observer.query(f'''SELECT pid FROM pg_stat_activity
            WHERE application_name='{name}' AND backend_type='walsender' AND datname=current_database()''')
        assert observer.query(f'SELECT pg_terminate_backend({int(exporter_pid)},5000)') == ['t']
        assert observer.query(f"SELECT NOT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name='{temporary}')") == ['t']
        reject_lost_snapshot(ordinary, snapshot)
        # An already-imported transaction can still observe the old snapshot,
        # which does not mean a replacement copier can import it.
        assert replacement.query(f'SELECT id,note FROM {source} ORDER BY id') == ['1|original-one', '2|original-two']
        replacement.query('ROLLBACK')

        # A live TCP connection is insufficient if the keeper issued another
        # replication command on it. The original export must stay idle.
        exporter.close()
        exporter = Session(replication)
        _, idle_snapshot = export_snapshot(exporter, temporary)
        replacement.query(import_sql(idle_snapshot))
        replacement.query('ROLLBACK')
        system, = exporter.query('IDENTIFY_SYSTEM')
        assert len(system.split('|')) == 4 and system.split('|')[-1]
        reject_lost_snapshot(ordinary, idle_snapshot)

        assert observer.query(slot_state) == [before]
        assert observer.query(f'SELECT id,note FROM {source} ORDER BY id') == [
            '1|original-one', '2|new-two', '3|new-three']
    finally:
        if replacement is not None:
            replacement.close()
        first.close()
        exporter.close()
        guard.close()
        try:
            observer.query(f'''DROP SCHEMA IF EXISTS {name} CASCADE;
                SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name='{retained}' ''')
        finally:
            observer.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('conninfo', help='keyword/value libpq connection string for a disposable PostgreSQL 18 primary')
    args = parser.parse_args()
    if args.conninfo.startswith(('postgresql://', 'postgres://')) or '=' not in args.conninfo:
        parser.error('use keyword/value conninfo and keep passwords out of the command line')
    exercise(args.conninfo)
    print('Native logical snapshot exporter lifetime checks passed')
