#!/usr/bin/env python3
"""Model a fenced schema cutover boundary against disposable PostgreSQL 18."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
import struct
import sys
import time
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'push_capture'))
from session import Session

PREFIX = b'lake_replication.schema_boundary.v1'


def boundary(records, token):
    """Find the containing pgoutput COMMIT for one transactional marker."""
    active_xid = None
    marked = False
    result = None
    for row_xid, frame in records:
        tag = frame[:1]
        if tag == b'B':
            if active_xid is not None or len(frame) != 21:
                raise ValueError('invalid pgoutput begin')
            active_xid = struct.unpack_from('!I', frame, 17)[0]
            if active_xid != row_xid:
                raise ValueError('pgoutput begin XID does not match slot record')
        elif tag == b'M':
            if len(frame) < 15 or frame[1] not in (0, 1):
                raise ValueError('invalid pgoutput message')
            prefix, separator, tail = frame[10:].partition(b'\0')
            if not separator or len(tail) < 4 or struct.unpack_from('!I', tail)[0] != len(tail) - 4:
                raise ValueError('invalid pgoutput message length')
            if prefix == PREFIX and tail[4:] == token:
                if frame[1] != 1 or active_xid is None or active_xid != row_xid or marked or result:
                    raise ValueError('ambiguous schema marker transaction')
                marked = True
        elif tag == b'C':
            if active_xid is None or active_xid != row_xid or len(frame) != 26:
                raise ValueError('invalid pgoutput commit')
            commit, end = struct.unpack_from('!QQ', frame, 2)
            if commit >= end:
                raise ValueError('invalid pgoutput commit boundary')
            if marked:
                result = (active_xid, commit, end)
            active_xid = None
            marked = False
    if active_xid is not None or result is None:
        raise ValueError('no complete schema marker transaction')
    return result


def lsn_number(value):
    high, low = value.split('/')
    return (int(high, 16) << 32) | int(low, 16)


def check(name, actual, expected):
    if actual != expected:
        raise AssertionError(f'{name}: expected {expected!r}, found {actual!r}')
    print('PASS', name, flush=True)


def verify_relation_lock_conflict(controller, publisher, oid, source):
    pid = int(publisher.query('SELECT pg_backend_pid()')[0])
    controller_pid = int(controller.query('SELECT pg_backend_pid()')[0])
    controller.query(f'BEGIN; LOCK TABLE ONLY {source} IN SHARE MODE')
    with ThreadPoolExecutor(max_workers=1) as executor:
        waiting = executor.submit(publisher.query,
            f'BEGIN; LOCK TABLE ONLY {source} IN SHARE UPDATE EXCLUSIVE MODE')
        try:
            deadline = time.monotonic() + 5
            while controller.query(f'''SELECT EXISTS (SELECT FROM pg_locks
                WHERE pid={pid} AND relation={oid} AND mode='ShareUpdateExclusiveLock'
                  AND NOT granted AND {controller_pid}=ANY(pg_blocking_pids(pid)))''') != ['t']:
                if waiting.done() or time.monotonic() >= deadline:
                    raise AssertionError('hard writer lock did not block publication')
                time.sleep(.02)
            print('PASS hard SHARE writer fence blocks the publication catalog guard', flush=True)
        finally:
            controller.query('ROLLBACK')
        waiting.result(timeout=10)
    publisher.query('ROLLBACK')


def run(connection):
    schema = 'lake_schema_boundary_' + uuid.uuid4().hex[:12]
    slot = schema
    # Both keys are signed int32 values. The first identifies the fixture lock
    # class and the second binds it to this disposable source relation.
    lock_class = 0x4C534243
    args = ['psql', '-XqAt', '-v', 'ON_ERROR_STOP=1', '-d', connection]
    with ExitStack() as stack:
        def connect():
            session = Session(args)
            stack.callback(session.close)
            session.query("SET synchronous_commit='on'; SET statement_timeout='10s'; "
                          "SET idle_in_transaction_session_timeout='30s'")
            return session

        controller, writer, publisher, decoder = (connect() for _ in range(4))
        controller.query(f'''CREATE SCHEMA {schema};
            CREATE TABLE {schema}.source(id bigint PRIMARY KEY);
            CREATE TABLE {schema}.mirror(id bigint PRIMARY KEY);
            CREATE PUBLICATION {schema} FOR TABLE {schema}.source''')
        stack.callback(controller.query, f'DROP PUBLICATION {schema}; DROP SCHEMA {schema} CASCADE')
        # Clear open transactions before object teardown if a check fails.
        for session in (controller, writer, publisher, decoder):
            stack.callback(session.query, 'ROLLBACK')
        oid = int(controller.query(f"SELECT '{schema}.source'::regclass::oid")[0])
        key = f'{lock_class}, {oid - 2**31}'
        start = decoder.query(f"SELECT lsn FROM pg_create_logical_replication_slot('{slot}','pgoutput',true)")[0]
        token = f'{schema}:old=1:new=2:{uuid.uuid4().hex}'.encode('ascii')
        emit = f"SELECT pg_logical_emit_message(true,'{PREFIX.decode()}', '{token.decode()}')"

        writer.query(f'''BEGIN; SELECT pg_advisory_xact_lock_shared({key});
            INSERT INTO {schema}.source VALUES (1)''')
        writer_xid = int(writer.query('SELECT pg_current_xact_id()::xid')[0])
        check('boundary cannot pass an outstanding cooperative writer',
              controller.query(f'SELECT pg_try_advisory_lock({key})'), ['f'])
        writer.query('COMMIT')
        check('controller obtains the source writer fence after commit',
              controller.query(f'SELECT pg_try_advisory_lock({key})'), ['t'])
        writer.query('BEGIN')
        check('cooperative write cannot begin while the fence is held',
              writer.query(f'SELECT pg_try_advisory_xact_lock_shared({key})'), ['f'])
        writer.query('ROLLBACK')

        verify_relation_lock_conflict(controller, publisher, oid, f'{schema}.source')
        # The production lock and copy guard coexist under the cooperative fence.
        writer.query(f'BEGIN; LOCK TABLE ONLY {schema}.source IN ACCESS SHARE MODE')
        publisher.query(f'BEGIN; LOCK TABLE ONLY {schema}.source IN SHARE UPDATE EXCLUSIVE MODE NOWAIT')
        check('catalog guard can lock during fenced drain and overlap the copy guard',
              publisher.query(f'SELECT count(*) FROM {schema}.source'), ['1'])
        publisher.query('ROLLBACK')
        writer.query('ROLLBACK')

        controller.query('BEGIN; ' + emit + '; ROLLBACK')
        # The matching aborted marker must never appear in the output. An
        # independent token in the same prefix must not satisfy the boundary.
        controller.query(f"SELECT pg_logical_emit_message(true,'{PREFIX.decode()}','other operation')")
        message_lsn = controller.query(emit)[0]
        records = decoder.query(f'''SELECT xid::text, encode(data,'hex')
            FROM pg_logical_slot_peek_binary_changes('{slot}',NULL,NULL,
                'proto_version','1','publication_names','{schema}','messages','true')''')
        frames = [(int(xid) if xid else None, bytes.fromhex(frame))
                  for xid, frame in (record.split('|', 1) for record in records)]
        xid, commit, end = boundary(frames, token)
        check('marker record precedes its containing transaction end',
              lsn_number(start) < lsn_number(message_lsn) <= commit < end, True)
        writer_end, = (struct.unpack_from('!Q', frame, 10)[0] for record_xid, frame in frames
                       if record_xid == writer_xid and frame[:1] == b'C')
        check('earlier source commit precedes the verified marker boundary', writer_end < end, True)
        check('non-consuming decode preserves slot confirmation', decoder.query(
            f"SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='{slot}'"), [start])
        check('decoded marker cannot advance final mirror by itself',
              controller.query(f'SELECT count(*) FROM {schema}.mirror'), ['0'])
        print(f'Observed schema marker xid={xid} end_lsn={end >> 32:X}/{end & 0xFFFFFFFF:X}', flush=True)
        controller.query(f'SELECT pg_advisory_unlock({key})')
        writer.query('BEGIN')
        check('cooperative writers resume after fence release',
              writer.query(f'SELECT pg_try_advisory_xact_lock_shared({key})'), ['t'])
        writer.query('ROLLBACK')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('connection', help='disposable PostgreSQL 18 connection with wal_level=logical and slot privileges')
    run(parser.parse_args().connection)


if __name__ == '__main__':
    main()
