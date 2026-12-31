#!/usr/bin/env python3
"""Exercise private keeper activation at small and large scales and verify recovery."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import tempfile
import time
import uuid
import zlib

from native_snapshot_exporter import Session, export_snapshot, import_sql
from native_snapshot_iceberg_activation import escaped_conninfo, wait_for_cdc
from native_snapshot_reservation import refuse
from native_snapshot_chunks import sql_key, sql_literal


LARGE_WORKER_ROWS = 250_000
LARGE_WORKER_PAGE_SIZE = 1024
LARGE_WORKER_NOTE = "rpad(id::text, 509 + (id <= 78833)::int, 'x')"
TYPED_WORKER_ROWS = (
    "('-2147483648'::integer,true,'-2147483648'::integer,'-32768'::smallint,'café, O''Brien'::text)",
    "(-1,false,2147483647,32767::smallint,'')",
    "(0,NULL,NULL,NULL,NULL)",
    "(1,false,-1,1::smallint,'before')",
    "('2147483647'::integer,true,0,0::smallint,'original tail')",
)


def large_note(varied):
    if not varied:
        return LARGE_WORKER_NOTE
    # Six independent 64-byte blocks give 512 printable characters.
    # Strip base64 line breaks to preserve the exact JSONB byte budget.
    blocks = ' || '.join(f'sha512(int8send(id::bigint*6+{i}))' for i in range(6))
    return f"left(replace(encode({blocks},'base64'),chr(10),''),509 + (id <= 78833)::int)"


def install_test_calls(control, schema, worker, *, multi=False):
    # These fixture-only definer wrappers let the actual registered login use
    # the private controller functions while retaining session_user fencing.
    admission_name, source_type = ('admit_native_snapshot_keepers', 'oid[]') if multi else (
        'admit_native_snapshot_keeper', 'oid')
    wrappers = (
        (admission_name, f'bigint,bigint,integer,{source_type},integer,bigint,bigint',
         'TABLE(attempt_id bigint,exporter_slot name)', True),
        ('check_native_snapshot_keeper', 'bigint,bigint,bigint,text,pg_lsn,bigint', 'boolean', False),
        ('attach_native_snapshot_copier', 'bigint,bigint,bigint,bigint,integer,timestamptz', 'bigint', False),
        ('native_snapshot_verifier_progress', 'bigint,bigint,bigint,oid',
         'TABLE(stage_relation oid,stage_name name,key_column name,snapshot_name text,consistent_lsn pg_lsn,'
         'next_chunk bigint,after_key bigint,row_count integer,terminal boolean,verified boolean)', True),
        ('verify_native_snapshot_chunk', 'bigint,bigint,bigint,oid,bigint,bigint,jsonb', 'boolean', False),
        ('activate_native_snapshot', 'bigint,bigint,bigint,oid', 'oid', False),
    )
    if schema.startswith('lake_direct_'):
        wrappers += (
            ('native_snapshot_copier_progress', 'bigint,bigint,bigint,bigint,oid',
             'TABLE(stage_relation oid,stage_name name,key_column name,next_chunk bigint,after_key bigint,'
             'complete boolean,snapshot_name text,staged_rows bigint,staged_bytes bigint,max_rows bigint,'
             'max_encoded_bytes bigint)', True),
            ('stage_native_snapshot_chunk', 'bigint,bigint,bigint,bigint,oid,bigint,bigint,jsonb,boolean',
             'boolean', False),
        )
    statements = ['BEGIN']
    for name, args, result, set_returning in wrappers:
        signature = f'{schema}.{name}({args})'
        positional = ','.join(f'${i}' for i in range(1, len(args.split(',')) + 1))
        select = 'SELECT * FROM ' if set_returning else 'SELECT '
        statements.extend((
            f'''CREATE FUNCTION {signature} RETURNS {result}
            LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp
            AS $$ {select}lake_replication.{name}({positional}) $$''',
            f'REVOKE ALL ON FUNCTION {signature} FROM PUBLIC',
            f'GRANT EXECUTE ON FUNCTION {signature} TO {worker}',
        ))
    if schema.startswith('lake_direct_'):
        control.query(';\n'.join(statements + ['COMMIT']))
        return
    statements.append(f'''GRANT EXECUTE ON FUNCTION lake_replication.native_snapshot_copier_progress(
        bigint,bigint,bigint,bigint,oid) TO {worker}''')
    statements.append(f'''GRANT EXECUTE ON FUNCTION lake_replication.stage_native_snapshot_chunk(
        bigint,bigint,bigint,bigint,oid,bigint,bigint,jsonb,boolean) TO {worker}''')
    control.query(';\n'.join(statements + ['COMMIT']))


def install_keeper_selector(control, scope, worker, page_size):
    control.query(f'''CREATE FUNCTION {scope}.keeper_page_size() RETURNS integer
        LANGUAGE sql SET search_path=pg_catalog AS $$ SELECT {page_size} $$;
        REVOKE ALL ON FUNCTION {scope}.keeper_page_size() FROM PUBLIC;
        GRANT EXECUTE ON FUNCTION {scope}.keeper_page_size() TO {worker}''')


def wait_until(session, query, *, timeout=15):
    deadline = time.monotonic() + timeout
    while session.query(query) != ['t']:
        if time.monotonic() >= deadline:
            raise AssertionError(f'condition not reached: {query}')
        time.sleep(0.1)


def wait_for_supervisor_polls(control, worker):
    # Require two completed polls on the same authenticated connection.
    polls = f"""SELECT pid,query_start FROM pg_stat_activity
        WHERE usename='{worker}' AND state='idle'
          AND query LIKE '%lake_replication.prepare_native_worker(%'"""
    wait_until(control, f'SELECT EXISTS ({polls})')
    pid, started = control.query(polls)[0].split('|')
    wait_until(control, f"""SELECT EXISTS (SELECT FROM ({polls}) p
        WHERE pid={int(pid)} AND query_start>{sql_literal(started)}::timestamptz)""")


def verify_abandoned_keeper(control, feedback, before, slot, sub, generation, attempt, temporary,
                            position, guard_pid, exporter_pid, source_oid, source, mirror, invisible, dispatch, worker):
    stage = f'lake_replication.native_snapshot_stage_{attempt}'
    staged, = map(json.loads, control.query(f'SELECT jsonb_agg(to_jsonb(s) ORDER BY id) FROM {stage} s'))
    assert staged == [dict(id=-9223372036854775808, note='original'), dict(id=0, note=None)]
    assert control.query(f'''SELECT staged_rows=2 AND next_chunk=1 AND NOT complete AND NOT verified
        FROM lake_replication.native_snapshot_copy_progress WHERE attempt_id={attempt}''') == ['t']
    assert control.query(invisible) == ['t']
    pending, = map(json.loads, control.query(feedback))
    assert pending == before
    keeper_state = f'''SELECT jsonb_build_object('reason',invalidation_reason,'activated',activated,
        'released',released_at IS NOT NULL,'dispatch_verified',dispatch_verified_at IS NOT NULL)
        FROM lake_replication.native_snapshot_keepers WHERE attempt_id={attempt}'''
    live, = map(json.loads, control.query(keeper_state))
    assert live == dict(reason=None, activated=False, released=False, dispatch_verified=False)
    assert control.query(f'''SELECT temporary AND active AND active_pid={exporter_pid}
        FROM pg_replication_slots WHERE slot_name='{temporary}' ''') == ['t']

    status = f'''SELECT snapshot_keeper_state,snapshot_cleanup_waiting,snapshot_keeper_age_seconds>=0
        FROM lake_replication.native_subscription_status WHERE subscription_id={sub}'''
    observations = control.query(status)
    assert observations == ['copying|f|t']
    # A missing exporter invalidates the snapshot, but the remaining guard
    # must keep the reservation and heap pinned until it also exits.
    assert control.query(f'SELECT pg_terminate_backend({exporter_pid},5000)') == ['t']
    wait_until(control, f"""SELECT invalidation_reason='exporter'
        FROM lake_replication.native_snapshot_keepers WHERE attempt_id={attempt}""")
    pinned, = map(json.loads, control.query(keeper_state))
    assert pinned == dict(reason='exporter', activated=False, released=False, dispatch_verified=False)
    assert control.query(f'''SELECT EXISTS (SELECT FROM lake_replication.native_snapshot_reservations
        WHERE attempt_id={attempt}) AND to_regclass('{stage}') IS NOT NULL
        AND NOT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name='{temporary}')''') == ['t']
    assert control.query(invisible) == ['t']
    assert json.loads(control.query(feedback)[0]) == before
    dispatch.query(f'BEGIN; LOCK TABLE ONLY {stage} IN ACCESS SHARE MODE')
    assert control.query(f'SELECT pg_terminate_backend({guard_pid},5000)') == ['t']
    # The supervisor cannot release the reservation while a reader holds
    # the heap. It must still complete preparation polls and observe stops.
    wait_for_supervisor_polls(control, worker)
    observations.extend(control.query(status))
    assert observations[-1] == 'cleanup_waiting|t|t'
    assert json.loads(control.query(feedback)[0]) == before
    assert control.query(f'''SELECT EXISTS (SELECT FROM lake_replication.native_snapshot_reservations
        WHERE attempt_id={attempt}) AND to_regclass('{stage}') IS NOT NULL''') == ['t']
    dispatch.query('COMMIT')

    # The supervisor must release the keeper before it can select bounded
    # bootstrap. Observe the durable cleanup without calling reconciliation.
    wait_until(control, f'''SELECT released_at IS NOT NULL FROM lake_replication.native_snapshot_keepers
        WHERE attempt_id={attempt}''')
    released, = map(json.loads, control.query(keeper_state))
    assert released == dict(pinned, released=True)
    assert control.query(f'''SELECT to_regclass('{stage}') IS NULL
        AND NOT EXISTS (SELECT FROM lake_replication.native_snapshot_reservations WHERE attempt_id={attempt})
        AND NOT EXISTS (SELECT FROM lake_replication.native_snapshot_copy_progress WHERE attempt_id={attempt})
        AND NOT EXISTS (SELECT FROM lake_replication.native_snapshot_chunk_receipts WHERE attempt_id={attempt})
        AND NOT EXISTS (SELECT FROM lake_replication.native_snapshot_activations WHERE subscription_id={sub})''') == ['t']

    scope = f'lake_direct_{sub}'
    wait_until(control, f'''SELECT EXISTS (SELECT FROM {scope}.snapshot_state)
        AND EXISTS (SELECT FROM pg_replication_slots WHERE slot_name='{slot}' AND active)''')
    snapshot, = map(json.loads, control.query(f'''SELECT to_jsonb(s) FROM {scope}.snapshot_state s'''))
    boundary = snapshot['consistent_lsn']
    assert control.query(f"SELECT '{boundary}'::pg_lsn > '{position}'::pg_lsn") == ['t']
    assert [snapshot['rows_copied'], snapshot['table_count']] == [4, 1]
    assert control.query(f'''SELECT rows_copied=4 AND input_bytes={snapshot['input_bytes']}
        FROM {scope}.snapshot_tables WHERE source_relation={source_oid}''') == ['t']
    receipt, = map(json.loads, control.query(f'SELECT to_jsonb(r) FROM lake_replication.native_receipt({sub}) r'))
    assert receipt == dict(published_lsn=boundary, replay_floor=boundary, commits=0, publications=0)
    target_oid, = map(int, control.query(f"SELECT '{mirror}'::regclass::oid"))
    read_rows = 'SELECT jsonb_agg(to_jsonb(s) ORDER BY id) FROM {} s'
    copied, = map(json.loads, control.query(read_rows.format(mirror)))
    assert copied == json.loads(control.query(read_rows.format(source))[0])
    bootstrap_slot, = map(json.loads, control.query(feedback))
    assert bootstrap_slot['stats_reset'] == before['stats_reset']

    control.query(f"INSERT INTO {source} VALUES (2,'after fresh bootstrap')")
    cdc = wait_for_cdc(control, slot, 1, boundary)
    final_rows, = map(json.loads, control.query(read_rows.format(mirror)))
    assert final_rows == json.loads(control.query(read_rows.format(source))[0])
    assert cdc['generation'] == generation
    assert control.query(f"SELECT '{mirror}'::regclass::oid") == [str(target_oid)]
    final_slot, = map(json.loads, control.query(feedback))
    assert final_slot['stats_reset'] == before['stats_reset']
    observations.extend(control.query(status))
    assert observations[-1] == '|f|'
    return dict(attempt_id=attempt, slot_name=slot, generation=generation, original_boundary=position,
                keeper_observations=observations,
                staged=staged, before=before, pending=pending, live=live, pinned=pinned, released=released,
                snapshot=snapshot, receipt=receipt, copied=copied, bootstrap_slot=bootstrap_slot,
                target_oid=target_oid, cdc=cdc, final_rows=final_rows, final_slot=final_slot)


def initializer_process(control, sub, generation, slot, blocked, attempt, *, crash_target=None):
    parent, = map(int, control.query(f'''SELECT ss.supervisor_pid
        FROM lake_replication.service_status ss
        JOIN lake_replication.native_registration n USING (subscription_id)
        WHERE n.subscription_id={sub} AND n.generation={generation} AND n.slot_name='{slot}'
          AND n.running AND ss.desired_state='running' AND ss.supervisor_pid>1'''))
    proc = Path('/proc')
    supervisor = proc / str(parent)
    binding = {f'LAKE_SUBSCRIPTION_ID={sub}'.encode(), f'LAKE_CONFIG_GENERATION={generation}'.encode()}
    expected = binding | {f'LAKE_DIRECT_SLOT={slot}'.encode(), f'LAKE_DIRECT_CONTROL_SCHEMA=lake_direct_{sub}'.encode()}
    with ExitStack() as processes:
        supervisor_fd = os.pidfd_open(parent)
        processes.callback(os.close, supervisor_fd)
        assert Path(os.readlink(supervisor / 'exe')).name == 'lake-replication-supervisor'
        supervisor_environment = set((supervisor / 'environ').read_bytes().split(b'\0'))
        assert (binding | {f'LAKE_SLOT={slot}'.encode(), b'LAKE_PUBLICATION_MODE=native'}) <= supervisor_environment
        children = (supervisor / 'task' / str(parent) / 'children').read_text().split()
        candidates = []
        for pid in map(int, children):
            child = proc / str(pid)
            try:
                fd = os.pidfd_open(pid)
                processes.callback(os.close, fd)
                if Path(os.readlink(child / 'exe')).name != 'lake-replication-direct-init':
                    continue
                actual_parent = int((child / 'stat').read_text().rsplit(')', 1)[1].split()[1])
                environment = set((child / 'environ').read_bytes().split(b'\0'))
            except (FileNotFoundError, ProcessLookupError):
                continue
            if actual_parent == parent and expected <= environment:
                candidates.append((pid, fd))
        assert len(candidates) == 1, f'expected one bound initializer under supervisor {parent}'
        pid, fd = candidates[0]
        assert control.query(f'SELECT EXISTS (SELECT FROM ({blocked}) b WHERE attempt_id={attempt})') == ['t']
        if crash_target:
            supervisor_crash = crash_target == 'supervisor'
            signal.pidfd_send_signal(supervisor_fd if supervisor_crash else fd, signal.SIGKILL)
            # The old initializer must exit after supervisor loss without a signal from the fixture.
            exited = select.poll()
            if supervisor_crash:
                exited.register(supervisor_fd, select.POLLIN)
                assert exited.poll(5000), f'supervisor {parent} did not exit after SIGKILL'
                exited.unregister(supervisor_fd)
            exited.register(fd, select.POLLIN)
            assert exited.poll(5000), f'initializer {pid} did not exit after {crash_target} SIGKILL'
    return dict(pid=pid, supervisor_pid=parent)


def install_copier_pause(control, schema, sub, chunk, *, source_oid=None):
    receipts = 'lake_replication.native_snapshot_chunk_receipts'
    source_filter = f' AND NEW.source_relation={source_oid}' if source_oid is not None else ''
    control.query(f'''CREATE FUNCTION {schema}.pause_copier() RETURNS trigger
        LANGUAGE plpgsql SET search_path=pg_catalog AS $$
        BEGIN
            PERFORM pg_advisory_xact_lock(1818321766,{sub});
            RETURN NEW;
        END $$;
        CREATE TRIGGER pause_copier BEFORE INSERT ON {receipts} FOR EACH ROW
            WHEN (NEW.chunk={chunk} AND NEW.copier_epoch=1{source_filter})
            EXECUTE FUNCTION {schema}.pause_copier();''')


def blocked_copier(worker, slot, sub, generation):
    return f'''SELECT k.attempt_id,k.copier_pid,k.consistent_lsn,k.snapshot_name FROM lake_replication.native_snapshot_keepers k
            JOIN pg_stat_activity a ON (a.pid,a.backend_start)=(k.copier_pid,k.copier_started_at)
            WHERE k.subscription_id={sub} AND k.generation={generation} AND k.copier_epoch=1
            AND k.slot_name='{slot}' AND NOT k.activated AND k.released_at IS NULL
            AND a.usename='{worker}' AND a.datname=current_database()
            AND a.application_name='lake_direct_snapshot_copier' AND a.wait_event='advisory'
            AND pg_backend_pid()=ANY(pg_blocking_pids(a.pid))'''


def blocked_activation(worker, slot, sub, generation):
    scope = f'lake_direct_{sub}'
    return f'''SELECT k.attempt_id,a.pid,k.consistent_lsn,k.snapshot_name
        FROM lake_replication.native_snapshot_keepers k
        JOIN lake_replication.native_snapshot_reservations r USING (attempt_id)
        JOIN pg_stat_activity a ON (a.pid,a.backend_start)=(r.backend_pid,r.backend_started_at)
        JOIN pg_locks l ON l.pid=a.pid
        WHERE k.subscription_id={sub} AND k.generation={generation} AND k.slot_name='{slot}'
          AND NOT k.activated AND k.released_at IS NULL
          AND a.usename='{worker}' AND a.datname=current_database()
          AND a.application_name='lake_direct_snapshot_control' AND a.wait_event='advisory'
          AND a.query=format('SELECT {scope}.activate_native_snapshot(%s,%s,%s,%s)',
              k.subscription_id,k.generation,k.attempt_id,r.source_tables[1])
          AND l.locktype='advisory' AND l.database=r.database_oid
          AND l.classid=1818321767 AND l.objid={sub} AND l.objsubid=2 AND NOT l.granted
          AND pg_backend_pid()=ANY(pg_blocking_pids(a.pid))'''


def verify_worker_keeper(control, dispatch, schema, worker, slot, sub, generation, source, mirror,
                         *, initializer_crash=False, activation_crash=False, supervisor_crash=False):
    scope = f'lake_direct_{sub}'
    keepers = 'lake_replication.native_snapshot_keepers'
    progress = 'lake_replication.native_snapshot_copy_progress'
    receipts = 'lake_replication.native_snapshot_chunk_receipts'
    activations = 'lake_replication.native_snapshot_activations'
    reservations = 'lake_replication.native_snapshot_reservations'
    install_test_calls(control, scope, worker)
    install_keeper_selector(control, scope, worker, 2)
    crash_during_activation = activation_crash or supervisor_crash
    fresh_retry = initializer_crash or crash_during_activation
    if not fresh_retry:
        # Interrupt only this isolated worker's imported, read-only verifier.
        # The controller can still commit page one. The replacement must
        # import the original snapshot and obtain the next durable boundary.
        control.query(f"""
            CREATE TABLE {schema}.verification_readers (attempt bigint, page bigint, reader integer);
            CREATE FUNCTION {schema}.observe_verifier() RETURNS trigger
            LANGUAGE plpgsql SET search_path=pg_catalog AS $$
            DECLARE reader_pid integer;
            BEGIN
                PERFORM pg_stat_clear_snapshot();
                SELECT pid INTO STRICT reader_pid FROM pg_stat_activity
                    WHERE datname=current_database() AND usename='{worker}'
                      AND application_name='lake_direct_snapshot_verifier' AND backend_type='client backend';
                INSERT INTO {schema}.verification_readers VALUES (NEW.attempt_id,NEW.verified_next_chunk,reader_pid);
                IF NEW.verified_next_chunk=1 AND NOT pg_terminate_backend(reader_pid,5000) THEN
                    RAISE EXCEPTION 'could not interrupt the verifier';
                END IF;
                RETURN NEW;
            END $$;
            CREATE TRIGGER observe_verifier AFTER UPDATE OF verified_next_chunk ON {progress}
                FOR EACH ROW WHEN (NEW.verified_next_chunk>OLD.verified_next_chunk
                    AND NEW.source_relation='{source}'::regclass)
                EXECUTE FUNCTION {schema}.observe_verifier();
        """)
    install_copier_pause(control, schema, sub, 1)
    # The receipt trigger runs after the Iceberg write and exact readback.
    # Keep the lock across both attempts so rollback can be inspected before
    # the replacement commits. Other modes exercise the polling retry window.
    activation_pause = (f'pg_advisory_xact_lock(1818321767,{sub})' if crash_during_activation else 'pg_sleep(3)')
    control.query(f'''CREATE TABLE {schema}.activation_observation (rows jsonb, progress jsonb, chunks jsonb);
        CREATE FUNCTION {schema}.observe_activation() RETURNS trigger
        LANGUAGE plpgsql SET search_path=pg_catalog AS $$
        BEGIN
            PERFORM {activation_pause};
            INSERT INTO {schema}.activation_observation
            SELECT (SELECT jsonb_agg(to_jsonb(t) ORDER BY id) FROM {mirror} t), to_jsonb(p),
                (SELECT jsonb_agg(to_jsonb(c) ORDER BY chunk) FROM {receipts} c
                 WHERE c.attempt_id=NEW.attempt_id)
            FROM {progress} p WHERE p.attempt_id=NEW.attempt_id;
            RETURN NEW;
        END $$;
        CREATE TRIGGER observe_activation AFTER INSERT ON {activations} FOR EACH ROW
            WHEN (NEW.subscription_id={sub}) EXECUTE FUNCTION {schema}.observe_activation();
        SELECT pg_stat_reset_replication_slot('{slot}');
        SELECT pg_advisory_lock(1818321766,{sub})''')
    feedback = f'''SELECT jsonb_build_object('active',s.active,'restart_lsn',s.restart_lsn,
        'confirmed_flush_lsn',s.confirmed_flush_lsn,'stats_reset',r.stats_reset)
        FROM pg_replication_slots s JOIN pg_stat_replication_slots r USING (slot_name)
        WHERE slot_name='{slot}' '''
    before, = map(json.loads, control.query(feedback))
    assert not before['active'] and before['stats_reset'] is not None
    invisible = f'''SELECT to_regclass('{mirror}') IS NULL
        AND NOT EXISTS (SELECT FROM {scope}.stream)
        AND NOT EXISTS (SELECT FROM {scope}.mapping)
        AND NOT EXISTS (SELECT FROM {scope}.snapshot_state)
        AND NOT EXISTS (SELECT FROM {scope}.snapshot_tables)
        AND NOT EXISTS (SELECT FROM lake_replication.native_receipt({sub}))
        AND NOT EXISTS (SELECT FROM {activations} WHERE subscription_id={sub})
        AND NOT EXISTS (SELECT FROM lake_replication.native_target_identity WHERE subscription_id={sub})'''
    read_rows = 'SELECT jsonb_agg(to_jsonb(s) ORDER BY id) FROM {} s'
    try:
        if crash_during_activation:
            control.query(f'SELECT pg_advisory_lock(1818321767,{sub})')
        if supervisor_crash:
            # Model a previous session that still owns the startup lock.
            startup_key = f"hashtextextended('lake-replication-supervisor:{sub}',0)"
            control.query(f'SELECT pg_advisory_lock({startup_key})')
        dispatch.query('COMMIT')
        if supervisor_crash:
            polls = f"""SELECT pid,query_start FROM pg_stat_activity
                WHERE application_name='lake-replication-supervisor:{sub}' AND state='idle'
                  AND datname=current_database() AND usename='{worker}'
                  AND query LIKE 'SELECT pg_try_advisory_lock(%'"""
            wait_until(control, f'SELECT EXISTS ({polls})')
            startup_pid, first_poll = control.query(polls)[0].split('|')
            wait_until(control, f'''SELECT EXISTS (SELECT FROM ({polls}) p WHERE pid={int(startup_pid)}
                AND query_start>{sql_literal(first_poll)}::timestamptz)''', timeout=4)
            assert control.query(invisible) == ['t']
            assert control.query(f'SELECT pg_advisory_unlock({startup_key})') == ['t']
        blocked = blocked_copier(worker, slot, sub, generation)
        wait_until(control, f'SELECT EXISTS ({blocked})')
        attempt_id, copier_pid, position, snapshot = control.query(blocked)[0].split('|')
        attempt, pid = int(attempt_id), int(copier_pid)
        stage = f'lake_replication.native_snapshot_stage_{attempt}'
        staged, = map(json.loads, control.query(read_rows.format(stage)))
        assert control.query(f'''SELECT staged_rows=2 AND next_chunk=1 AND after_key=0 AND NOT complete
            FROM {progress} WHERE attempt_id={attempt}''') == ['t']
        assert json.loads(control.query(feedback)[0]) == before
        assert control.query(invisible) == ['t']
        control.query(f"BEGIN; UPDATE {source} SET note='retained'; INSERT INTO {source} VALUES (1,'retained'); COMMIT")
        if fresh_retry:
            temporary, = control.query(f'''SELECT r.exporter_slot FROM {reservations} r
                JOIN pg_replication_slots s ON s.slot_name=r.exporter_slot AND s.active_pid=r.exporter_pid
                WHERE r.attempt_id={attempt} AND s.temporary AND s.active''')
            committed_rows, = map(json.loads, control.query(read_rows.format(source)))
            assert committed_rows == [dict(id=key, note='retained')
                                      for key in (-9223372036854775808, 0, 1, 9223372036854775807)]
            if crash_during_activation:
                blocked = blocked_activation(worker, slot, sub, generation)
                assert control.query(f'SELECT pg_advisory_unlock(1818321766,{sub})') == ['t']
                old_activation = f'{blocked} AND k.attempt_id={attempt}'
                wait_until(control, f'SELECT EXISTS ({old_activation})', timeout=60)
                _, activation_pid, _, _ = control.query(old_activation)[0].split('|')
                activation_pid = int(activation_pid)
                assert control.query(f'''SELECT verified AND staged_rows=3 AND verified_rows=3
                    FROM {progress} WHERE attempt_id={attempt}''') == ['t']
                assert control.query(invisible) == ['t']
            before_crash, = map(json.loads, control.query(feedback))
            assert before_crash == before
            if supervisor_crash:
                postmaster_start, = control.query('SELECT pg_postmaster_start_time()')
            crashed = initializer_process(control, sub, generation, slot, blocked, attempt,
                                          crash_target='supervisor' if supervisor_crash else 'initializer')
            old_attempt, old_position, old_snapshot = attempt, position, snapshot
            old_keeper = f'''SELECT jsonb_build_object('reason',invalidation_reason,'activated',activated,
                'dispatch_verified',dispatch_verified_at IS NOT NULL,'released',released_at IS NOT NULL)
                FROM {keepers} WHERE attempt_id={old_attempt}'''
            replacement_wait = f'{blocked} AND k.attempt_id>{old_attempt}'
            wait_until(control, f'SELECT EXISTS ({replacement_wait})', timeout=60 if crash_during_activation else 15)
            attempt_id, replacement_backend, position, snapshot = control.query(replacement_wait)[0].split('|')
            attempt = int(attempt_id)
            replacement = initializer_process(control, sub, generation, slot, blocked, attempt)
            assert replacement['pid'] != crashed['pid']
            if supervisor_crash:
                assert replacement['supervisor_pid'] != crashed['supervisor_pid']
                assert control.query('SELECT pg_postmaster_start_time()') == [postmaster_start]
            else:
                assert replacement['supervisor_pid'] == crashed['supervisor_pid']
            released, = map(json.loads, control.query(old_keeper))
            assert released['reason'] in ('guard', 'exporter')
            assert released == dict(reason=released['reason'], activated=False, dispatch_verified=False, released=True)
            assert control.query(f'''SELECT to_regclass('{stage}') IS NULL
                AND NOT EXISTS (SELECT FROM {reservations} WHERE attempt_id={old_attempt})
                AND NOT EXISTS (SELECT FROM {progress} WHERE attempt_id={old_attempt})
                AND NOT EXISTS (SELECT FROM {receipts} WHERE attempt_id={old_attempt})
                AND NOT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name='{temporary}')''') == ['t']
            assert snapshot != old_snapshot
            assert control.query(f"SELECT '{position}'::pg_lsn > '{old_position}'::pg_lsn") == ['t']
            replacement_stage = f'lake_replication.native_snapshot_stage_{attempt}'
            replacement_staged, = map(json.loads, control.query(read_rows.format(replacement_stage)))
            if crash_during_activation:
                assert replacement_staged == committed_rows
                assert int(replacement_backend) != activation_pid
                assert control.query(f'SELECT NOT EXISTS (SELECT FROM pg_stat_activity '
                                     f'WHERE pid={activation_pid})') == ['t']
            else:
                assert replacement_staged == committed_rows[:2]
            assert control.query(invisible) == ['t']
            pending, = map(json.loads, control.query(feedback))
            assert pending == before
        else:
            assert control.query(f'''SELECT pg_terminate_backend(copier_pid,5000)
                FROM ({blocked}) b WHERE copier_pid={pid}''') == ['t']
    finally:
        control.query('SELECT pg_advisory_unlock_all()')

    wait_until(control, f'''SELECT activated AND released_at IS NOT NULL AND dispatch_verified_at>=released_at
        FROM {keepers} WHERE attempt_id={attempt}''')
    copier_epoch, replacement_pid = map(int, control.query(f'''SELECT copier_epoch,copier_pid FROM {keepers}
        WHERE attempt_id={attempt}''')[0].split('|'))
    expected_epoch = 1 if fresh_retry else 2
    assert copier_epoch == expected_epoch and replacement_pid != pid
    observation, = control.query(f'SELECT jsonb_build_array(rows,progress,chunks) FROM {schema}.activation_observation')
    rows, copy, chunks = json.loads(observation)
    original = [dict(id=-9223372036854775808, note='original'), dict(id=0, note=None),
                dict(id=9223372036854775807, note='café')]
    expected_rows = committed_rows if fresh_retry else original
    assert staged == original[:2] and rows == expected_rows
    assert [[c[k] for k in ('chunk', 'after_key', 'row_count', 'terminal', 'copier_epoch')] for c in chunks] == [
        [0, None, 2, False, 1], [1, 0, len(expected_rows) - 2, True, expected_epoch]]
    assert copy['verified'] and copy['verified_copier_epoch'] == expected_epoch
    assert copy['staged_rows'] == copy['verified_rows'] == len(expected_rows)
    assert copy['staged_bytes'] == copy['verified_bytes'] > 0
    receipt, = map(json.loads, control.query(f'SELECT to_jsonb(a) FROM {activations} a WHERE attempt_id={attempt}'))
    target_oid, = map(int, control.query(f"SELECT '{mirror}'::regclass::oid"))
    source_oid, = map(int, control.query(f"SELECT '{source}'::regclass::oid"))
    assert [receipt['attempt_id'], receipt['subscription_id'], receipt['generation'], receipt['slot_name'],
            int(receipt['source_relation']), int(receipt['target_relation'])] == [
        attempt, sub, generation, slot, source_oid, target_oid]
    assert receipt['published_lsn'] == receipt['replay_lsn'] == position
    assert receipt['copied_rows'] == len(expected_rows) and receipt['copied_bytes'] == copy['verified_bytes']
    if fresh_retry:
        snapshot_state, = map(json.loads, control.query(f'SELECT to_jsonb(s) FROM {scope}.snapshot_state s'))
        assert [snapshot_state[key] for key in ('snapshot_name', 'consistent_lsn', 'rows_copied', 'input_bytes')] == [
            snapshot, position, len(expected_rows), copy['verified_bytes']]
        managed_receipt, = map(json.loads, control.query(
            f'SELECT to_jsonb(r) FROM lake_replication.native_receipt({sub}) r'))
        assert managed_receipt == dict(published_lsn=position, replay_floor=position, commits=0, publications=0)
        previous, commits = position, 1
    else:
        replay = wait_for_cdc(control, slot, 1, position)
        assert replay['generation'] == generation
        previous, commits = replay['published_lsn'], 2
    control.query(f"INSERT INTO {source} VALUES (2,'after activation')")
    continued = wait_for_cdc(control, slot, commits, previous)
    assert continued['generation'] == generation
    final_rows, = map(json.loads, control.query(read_rows.format(mirror)))
    assert final_rows == json.loads(control.query(read_rows.format(source))[0])
    assert control.query(f"SELECT '{mirror}'::regclass::oid") == [str(target_oid)]
    final_slot, = map(json.loads, control.query(feedback))
    assert final_slot['stats_reset'] == before['stats_reset']
    if fresh_retry:
        result = dict(generation=generation, slot_name=slot, target_oid=target_oid, attempt_id=attempt,
                      old_attempt_id=old_attempt, old_boundary=old_position, old_snapshot_name=old_snapshot,
                      boundary=position, snapshot_name=snapshot, crashed=crashed, replacement=replacement,
                      released=released, copier_epoch=copier_epoch, staged=staged, replacement_staged=replacement_staged,
                      copied=rows, progress=copy, chunks=chunks, receipt=receipt, snapshot_state=snapshot_state,
                      managed_receipt=managed_receipt, continued=continued, final_rows=final_rows,
                      retained_slot_before=before, retained_slot_pending=pending, retained_slot_final=final_slot)
        if crash_during_activation:
            result.update(crash_phase='activation_receipt', activation_backend_pid=activation_pid,
                          replacement_activation_backend_pid=int(replacement_backend),
                          retained_slot_at_crash=before_crash)
        if supervisor_crash:
            assert continued['publications'] == 1
            assert control.query('SELECT pg_postmaster_start_time()') == [postmaster_start]
            result.update(crash_target='supervisor', crashed_initializer_exited=True,
                          startup_retry_backend=int(startup_pid),
                          postmaster_start_time=postmaster_start)
        return result
    readers, = map(json.loads, control.query(f"""SELECT jsonb_agg(to_jsonb(r) ORDER BY page)
        FROM {schema}.verification_readers r"""))
    assert [(r['attempt'], r['page']) for r in readers] == [(attempt, 1), (attempt, 2)]
    assert readers[0]['reader'] != readers[1]['reader']
    return dict(verification_readers=readers, generation=generation, attempt_id=attempt, target_oid=target_oid, copier_epoch=copier_epoch,
                killed_pid=pid, replacement_pid=replacement_pid, staged=staged, copied=rows, progress=copy,
                chunks=chunks, receipt=receipt, boundary=position, replay=replay, continued=continued,
                final_rows=final_rows, retained_slot_before=before, retained_slot_final=final_slot)


def verify_multi_worker_keeper(control, dispatch, schema, worker, slot, sub, generation, sources, mirrors):
    scope = f'lake_direct_{sub}'
    keepers = 'lake_replication.native_snapshot_keepers'
    progress = 'lake_replication.native_snapshot_copy_progress'
    receipts = 'lake_replication.native_snapshot_chunk_receipts'
    activations = 'lake_replication.native_snapshot_activations'
    reservations = 'lake_replication.native_snapshot_reservations'
    identities = 'lake_replication.native_target_identity'
    first, second = sources
    first_mirror, second_mirror = mirrors
    first_oid, second_oid = map(int, control.query(f"SELECT '{first}'::regclass::oid; SELECT '{second}'::regclass::oid"))
    source_oids = (first_oid, second_oid)
    read_rows = 'SELECT jsonb_agg(to_jsonb(t) ORDER BY id) FROM {} t'
    originals = [json.loads(control.query(read_rows.format(source))[0]) for source in sources]
    install_test_calls(control, scope, worker, multi=True)
    install_keeper_selector(control, scope, worker, 2)
    install_copier_pause(control, schema, sub, 1, source_oid=second_oid)

    # At the end of activation, record both relations before retained WAL can
    # change them. Hold the commit while another session checks visibility.
    observation_table = f'{schema}.activation_observation'
    control.query(f'''CREATE TABLE {observation_table} (
            source_oid oid PRIMARY KEY, rows jsonb, progress jsonb, chunks jsonb, managed_receipt jsonb);
        CREATE FUNCTION {schema}.observe_multi_activation() RETURNS trigger
        LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
        BEGIN
            IF NEW.source_relation={second_oid} THEN
                PERFORM pg_advisory_xact_lock(1818321767,{sub});
            END IF;
            INSERT INTO {observation_table}
            SELECT NEW.source_relation,
                CASE NEW.source_relation
                    WHEN {first_oid} THEN ({read_rows.format(first_mirror)})
                    WHEN {second_oid} THEN ({read_rows.format(second_mirror)}) END,
                to_jsonb(p), (SELECT jsonb_agg(to_jsonb(c) ORDER BY c.chunk) FROM {receipts} c
                              WHERE (c.attempt_id,c.source_relation)=(NEW.attempt_id,NEW.source_relation)),
                (SELECT to_jsonb(r) FROM lake_replication.native_receipt({sub}) r)
            FROM {progress} p WHERE (p.attempt_id,p.source_relation)=(NEW.attempt_id,NEW.source_relation);
            RETURN NEW;
        END $$;
        REVOKE ALL ON FUNCTION {schema}.observe_multi_activation() FROM PUBLIC;
        CREATE CONSTRAINT TRIGGER observe_multi_activation AFTER INSERT ON {activations}
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.subscription_id={sub})
        EXECUTE FUNCTION {schema}.observe_multi_activation();
        SELECT pg_stat_reset_replication_slot('{slot}');
        SELECT pg_advisory_lock(1818321766,{sub}); SELECT pg_advisory_lock(1818321767,{sub})''')
    feedback = f'''SELECT jsonb_build_object('active',s.active,'restart_lsn',s.restart_lsn,
        'confirmed_flush_lsn',s.confirmed_flush_lsn,'stats_reset',r.stats_reset)
        FROM pg_replication_slots s JOIN pg_stat_replication_slots r USING (slot_name)
        WHERE slot_name='{slot}' '''
    before, = map(json.loads, control.query(feedback))
    assert not before['active'] and before['stats_reset'] is not None
    invisible = f'''SELECT to_regclass('{first_mirror}') IS NULL AND to_regclass('{second_mirror}') IS NULL
        AND NOT EXISTS (SELECT FROM {scope}.stream)
        AND NOT EXISTS (SELECT FROM {scope}.mapping)
        AND NOT EXISTS (SELECT FROM {scope}.snapshot_state)
        AND NOT EXISTS (SELECT FROM {scope}.snapshot_tables)
        AND NOT EXISTS (SELECT FROM lake_replication.native_receipt({sub}))
        AND NOT EXISTS (SELECT FROM {activations} WHERE subscription_id={sub})
        AND NOT EXISTS (SELECT FROM {identities} WHERE subscription_id={sub})
        AND NOT EXISTS (SELECT FROM {observation_table})'''
    try:
        dispatch.query('COMMIT')
        blocked = blocked_copier(worker, slot, sub, generation)
        wait_until(control, f'SELECT EXISTS ({blocked})', timeout=60)
        attempt_text, pid_text, position, snapshot = control.query(blocked)[0].split('|')
        attempt, pid = int(attempt_text), int(pid_text)
        stage_names = [f'native_snapshot_stage_{attempt}_{oid}' for oid in source_oids]
        staged = [json.loads(control.query(read_rows.format(f'lake_replication.{stage}'))[0])
                  for stage in stage_names]
        assert staged == [originals[0], originals[1][:2]]
        assert control.query(f'''SELECT source_relation,stage_name,staged_rows,next_chunk,after_key,complete
            FROM {progress} WHERE attempt_id={attempt} ORDER BY source_relation''') == [
                f'{first_oid}|{stage_names[0]}|3|2|9223372036854775807|t',
                f'{second_oid}|{stage_names[1]}|2|1|20|f',
        ]
        reservation, = map(json.loads, control.query(f'''SELECT to_jsonb(r) FROM {reservations} r
            JOIN pg_replication_slots s ON s.slot_name=r.exporter_slot AND s.active_pid=r.exporter_pid
            WHERE r.attempt_id={attempt} AND s.temporary AND s.active'''))
        assert list(map(int, reservation['source_tables'])) == list(source_oids)
        assert control.query(invisible) == ['t']
        assert json.loads(control.query(feedback)[0]) == before
        # Change already staged and pending keys under one source commit.
        control.query(f'''BEGIN;
            UPDATE {first} SET note='first retained update' WHERE id='-9223372036854775808'::bigint;
            INSERT INTO {first} VALUES (1,'first retained insert');
            DELETE FROM {first} WHERE id=0;
            UPDATE {second} SET note='second retained update' WHERE id=40;
            DELETE FROM {second} WHERE id=20;
            INSERT INTO {second} VALUES (25,NULL);
            COMMIT''')
        assert control.query(f'''SELECT pg_terminate_backend(copier_pid,5000)
            FROM ({blocked}) b WHERE copier_pid={pid}''') == ['t']
        assert control.query(f'SELECT pg_advisory_unlock(1818321766,{sub})') == ['t']

        pending_activation = f'{blocked_activation(worker, slot, sub, generation)} AND k.attempt_id={attempt}'
        wait_until(control, f'SELECT EXISTS ({pending_activation})', timeout=60)
        _, activation_pid, pending_position, pending_snapshot = control.query(pending_activation)[0].split('|')
        assert (pending_position, pending_snapshot) == (position, snapshot)
        assert control.query(invisible) == ['t']
        pending = json.loads(control.query(feedback)[0])
        assert pending == before
    finally:
        control.query('SELECT pg_advisory_unlock_all()')

    wait_until(control, f'''SELECT activated AND released_at IS NOT NULL AND dispatch_verified_at>=released_at
        FROM {keepers} WHERE attempt_id={attempt}''', timeout=60)
    rows = control.query(f'''SELECT attempt_id,copier_epoch,copier_pid,consistent_lsn,snapshot_name
        FROM {keepers} WHERE subscription_id={sub}''')
    keeper, = rows
    keeper_attempt, epoch, replacement_pid, keeper_position, keeper_snapshot = keeper.split('|')
    assert int(keeper_attempt) == attempt and int(epoch) == 2 and int(replacement_pid) != pid
    assert (keeper_position, keeper_snapshot) == (position, snapshot)
    observations = list(map(json.loads, control.query(f'''SELECT to_jsonb(o) FROM {observation_table} o
        ORDER BY source_oid''')))
    activation_receipts = list(map(json.loads, control.query(f'''SELECT to_jsonb(a) FROM {activations} a
        WHERE subscription_id={sub} ORDER BY source_relation''')))
    assert len(observations) == len(activation_receipts) == 2
    target_oids = [int(control.query(f"SELECT '{mirror}'::regclass::oid")[0]) for mirror in mirrors]
    assert target_oids[0] != target_oids[1]
    managed_receipt = dict(published_lsn=position, replay_floor=position, commits=0, publications=0)
    expected_chunks = (
        [(0, None, 0, 2, False, 1), (1, 0, 9223372036854775807, 1, True, 1)],
        [(0, None, 20, 2, False, 1), (1, 20, 40, 2, False, 2), (2, 40, 50, 1, True, 2)],
    )
    for index, (observation, receipt) in enumerate(zip(observations, activation_receipts)):
        copy, chunks = observation['progress'], observation['chunks']
        assert int(observation['source_oid']) == int(copy['source_relation']) == source_oids[index]
        assert observation['rows'] == originals[index] and observation['managed_receipt'] == managed_receipt
        assert [tuple(c[k] for k in ('chunk', 'after_key', 'last_key', 'row_count', 'terminal', 'copier_epoch'))
                for c in chunks] == expected_chunks[index]
        assert copy['attempt_id'] == attempt and copy['stage_name'] == stage_names[index]
        assert copy['verified'] and copy['verified_copier_epoch'] == index + 1
        assert copy['staged_rows'] == copy['verified_rows'] == receipt['copied_rows'] == len(originals[index])
        assert copy['staged_bytes'] == copy['verified_bytes'] == receipt['copied_bytes'] > 0
        assert copy['verified_bytes'] == sum(c['encoded_bytes'] for c in chunks)
        assert [receipt['attempt_id'], receipt['subscription_id'], receipt['generation'], receipt['slot_name'],
                int(receipt['source_relation']), int(receipt['target_relation'])] == [
            attempt, sub, generation, slot, source_oids[index], target_oids[index]]
        assert receipt['published_lsn'] == receipt['replay_lsn'] == position
    snapshot_state, = map(json.loads, control.query(f'SELECT to_jsonb(s) FROM {scope}.snapshot_state s'))
    assert [snapshot_state[key] for key in ('table_count', 'snapshot_name', 'consistent_lsn',
                                            'rows_copied', 'input_bytes')] == [
        2, snapshot, position, sum(a['copied_rows'] for a in activation_receipts),
        sum(a['copied_bytes'] for a in activation_receipts)]
    assert control.query(f'''SELECT source_relation,rows_copied,input_bytes FROM {scope}.snapshot_tables
        ORDER BY source_relation''') == [f'{int(a["source_relation"])}|{a["copied_rows"]}|{a["copied_bytes"]}'
                                         for a in activation_receipts]
    assert control.query(f'''SELECT NOT EXISTS (SELECT FROM {reservations} WHERE subscription_id={sub})
        AND NOT EXISTS (SELECT FROM {progress} WHERE attempt_id={attempt})
        AND NOT EXISTS (SELECT FROM {receipts} WHERE attempt_id={attempt})
        AND NOT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name='{reservation['exporter_slot']}')
        AND NOT EXISTS (SELECT FROM pg_stat_activity WHERE (pid,backend_start) IN (
            ({reservation['guard_pid']},{sql_literal(reservation['guard_started_at'])}::timestamptz),
            ({reservation['exporter_pid']},{sql_literal(reservation['exporter_started_at'])}::timestamptz)))
        AND to_regclass('lake_replication.{stage_names[0]}') IS NULL
        AND to_regclass('lake_replication.{stage_names[1]}') IS NULL''') == ['t']

    replay = wait_for_cdc(control, slot, 1, position)
    assert replay['generation'] == generation and replay['publications'] == 1
    retained_rows = [json.loads(control.query(read_rows.format(mirror))[0]) for mirror in mirrors]
    assert retained_rows == [
        [dict(id=-9223372036854775808, note='first retained update'), dict(id=1, note='first retained insert'),
         originals[0][-1]],
        [originals[1][0], dict(id=25, note=None), originals[1][2],
         dict(id=40, note='second retained update'), originals[1][-1]],
    ]
    control.query(f'''BEGIN;
        INSERT INTO {first} VALUES (2,'after activation');
        INSERT INTO {second} VALUES (60,'after activation');
        COMMIT''')
    continued = wait_for_cdc(control, slot, 2, replay['published_lsn'])
    assert continued['generation'] == generation and continued['publications'] == 2
    final_rows = [json.loads(control.query(read_rows.format(mirror))[0]) for mirror in mirrors]
    assert final_rows == [json.loads(control.query(read_rows.format(source))[0]) for source in sources]
    assert target_oids == [int(control.query(f"SELECT '{mirror}'::regclass::oid")[0]) for mirror in mirrors]
    final_slot, = map(json.loads, control.query(feedback))
    assert final_slot['stats_reset'] == before['stats_reset']
    return dict(subscription_id=sub, generation=generation, slot_name=slot, attempt_id=attempt,
                source_oids=source_oids, target_oids=target_oids, boundary=position, snapshot_name=snapshot,
                killed_pid=pid, replacement_pid=int(replacement_pid), copier_epoch=int(epoch),
                activation_backend_pid=int(activation_pid), staged_rows=staged, observations=observations,
                activation_receipts=activation_receipts, snapshot_state=snapshot_state, cleanup_verified=True,
                retained_slot_before=before, retained_slot_pending=pending, retained_slot_final=final_slot,
                replay=replay, retained_rows=retained_rows, continued=continued, final_rows=final_rows)


def verify_typed_worker_keeper(control, dispatch, schema, worker, slot, sub, generation, source, mirror):
    scope = f'lake_direct_{sub}'
    keepers = 'lake_replication.native_snapshot_keepers'
    source_oid, = map(int, control.query(f"SELECT '{source}'::regclass::oid"))

    def rows_match(relation, rows):
        return f'''WITH expected AS (VALUES {','.join(rows)}), actual AS MATERIALIZED (
            SELECT id,flag,count32,count16,t COLLATE "C" FROM {relation})
            SELECT NOT EXISTS (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)
               AND NOT EXISTS (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)'''

    def check_published_rows(expected):
        # Compare the heap against explicit expected values in PostgreSQL.
        # Separate ordered scans avoid pushing a VALUES/EXCEPT CTE into the reader.
        assert control.query(rows_match(source, expected)) == ['t']
        read = 'SELECT to_jsonb(m.*)::text FROM {} m ORDER BY id'
        assert control.query(read.format(mirror)) == control.query(read.format(source))

    def columns_match(relation):
        return f'''SELECT array_agg(attname || ':' || format_type(atttypid,atttypmod) || ':' || attnotnull::text
                                   ORDER BY attnum)
            = ARRAY['id:integer:true','flag:boolean:false','count32:integer:false','count16:smallint:false','t:text:false']
            FROM pg_attribute WHERE attrelid='{relation}'::regclass AND attnum>0 AND NOT attisdropped'''

    install_test_calls(control, scope, worker)
    install_keeper_selector(control, scope, worker, 2)
    install_copier_pause(control, schema, sub, 1, source_oid=source_oid)
    observation = f'{schema}.typed_activation'
    # Observe the committed snapshot's contents inside activation, before CDC
    # can replace the original values. The observation commits with the mirror.
    control.query(f'''CREATE TABLE {observation} (copied_rows integer, rows_exact boolean, columns_exact boolean);
        CREATE FUNCTION {schema}.observe_typed_activation() RETURNS trigger
        LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
        BEGIN
            INSERT INTO {observation} VALUES (NEW.copied_rows,
                ({rows_match(mirror, TYPED_WORKER_ROWS)}), ({columns_match(mirror)}));
            RETURN NULL;
        END $$;
        REVOKE ALL ON FUNCTION {schema}.observe_typed_activation() FROM PUBLIC;
        CREATE CONSTRAINT TRIGGER observe_typed_activation
        AFTER INSERT ON lake_replication.native_snapshot_activations
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.subscription_id={sub})
        EXECUTE FUNCTION {schema}.observe_typed_activation();
        SELECT pg_advisory_lock(1818321766,{sub})''')
    feedback = f"SELECT restart_lsn,confirmed_flush_lsn,active FROM pg_replication_slots WHERE slot_name='{slot}'"
    before, = control.query(feedback)
    assert before.endswith('|f')
    retained_insert = "(2,true,'-2147483648'::integer,'-32768'::smallint,'new, café')"
    retained_rows = (
        "(-3,NULL::boolean,0,32767::smallint,'retained'::text)",
        *TYPED_WORKER_ROWS[2:4],
        retained_insert,
        "('2147483647'::integer,false,2147483647,NULL,NULL)",
    )
    try:
        dispatch.query('COMMIT')
        blocked = blocked_copier(worker, slot, sub, generation)
        wait_until(control, f'SELECT EXISTS ({blocked})', timeout=60)
        attempt_text, _, position, _ = control.query(blocked)[0].split('|')
        attempt = int(attempt_text)
        stage = f'lake_replication.native_snapshot_stage_{attempt}'
        assert control.query(rows_match(stage, TYPED_WORKER_ROWS[:2])) == ['t']
        assert control.query(columns_match(stage)) == ['t']
        # Change a committed stage key and a key beyond the blocked page.
        control.query(f'''BEGIN;
            UPDATE {source} SET id=-3,flag=NULL,count32=0,count16=32767,t='retained'
                WHERE id='-2147483648'::integer;
            UPDATE {source} SET flag=false,count32=2147483647,count16=NULL,t=NULL
                WHERE id='2147483647'::integer;
            DELETE FROM {source} WHERE id=-1;
            INSERT INTO {source} VALUES {retained_insert};
            COMMIT''')
        assert control.query(rows_match(source, retained_rows)) == ['t']
        assert control.query(feedback) == [before]
        assert control.query(f'''SELECT to_regclass('{mirror}') IS NULL
            AND NOT EXISTS (SELECT FROM {observation})''') == ['t']
    finally:
        control.query(f'SELECT pg_advisory_unlock(1818321766,{sub})')

    wait_until(control, f'''SELECT activated AND released_at IS NOT NULL AND dispatch_verified_at>=released_at
        FROM {keepers} WHERE attempt_id={attempt}''', timeout=60)
    observed, = control.query(f'SELECT copied_rows,rows_exact,columns_exact FROM {observation}')
    copied_rows, snapshot_exact, columns_exact = observed.split('|')
    assert (int(copied_rows), snapshot_exact, columns_exact) == (len(TYPED_WORKER_ROWS), 't', 't')
    replay = wait_for_cdc(control, slot, 1, position)
    assert replay['generation'] == generation and replay['publications'] == 1
    check_published_rows(retained_rows)
    target_oid, = map(int, control.query(f"SELECT '{mirror}'::regclass::oid"))

    new_row = "(-2,true,NULL,32767::smallint,'after activation')"
    control.query(f'''BEGIN;
        UPDATE {source} SET flag=false,count16=0,t='' WHERE id=0;
        INSERT INTO {source} VALUES {new_row};
        COMMIT''')
    continued = wait_for_cdc(control, slot, 2, replay['published_lsn'])
    assert continued['generation'] == generation and continued['publications'] == 2
    final_rows = (retained_rows[0], "(0,false,NULL,0::smallint,'')", *retained_rows[2:], new_row)
    check_published_rows(final_rows)
    assert control.query(columns_match(mirror)) == ['t']
    assert control.query(f"SELECT '{mirror}'::regclass::oid") == [str(target_oid)]
    types, = map(json.loads, control.query(f'''SELECT jsonb_object_agg(attname,format_type(atttypid,atttypmod))
        FROM pg_attribute WHERE attrelid={target_oid} AND attnum>0 AND NOT attisdropped'''))
    return dict(attempt_id=attempt, subscription_id=sub, generation=generation, slot_name=slot,
                source_oid=source_oid, target_oid=target_oid, boundary=position, copied_rows=int(copied_rows),
                types=types, staged_exact=True, snapshot_exact=True, retained_exact=True, continued_exact=True,
                retained_slot_held=True, replay=replay, continued=continued)


def verify_large_worker_keeper(conninfo, control, dispatch, schema, worker, slot, sub, generation, source, mirror,
                               *, varied):
    scope = f'lake_direct_{sub}'
    keepers = 'lake_replication.native_snapshot_keepers'
    progress = 'lake_replication.native_snapshot_copy_progress'
    activations = 'lake_replication.native_snapshot_activations'
    page_size = LARGE_WORKER_PAGE_SIZE
    source_rows, source_bytes = map(int, control.query(f'''
        SELECT count(*), sum(octet_length(note)) FROM {source}''')[0].split('|'))
    assert source_rows == LARGE_WORKER_ROWS and source_bytes == 127_328_833
    sample = ''.join(control.query(f'SELECT note FROM {source} ORDER BY id LIMIT 1024')).encode('ascii')
    compression = dict(sample_bytes=len(sample), zlib_bytes=len(zlib.compress(sample, 6)))
    assert len(sample) == 1024 * 510

    install_test_calls(control, scope, worker)
    control.query('SELECT lake_replication.set_native_filesystem_limits(1,1); '
                  'SELECT lake_replication.set_native_keeper_wal_limit(1073741824)')
    install_keeper_selector(control, scope, worker, page_size)
    install_copier_pause(control, schema, sub, 128)
    # Capture the exact snapshot and initial receipt inside activation. The
    # supervisor can remove progress and start CDC before the next poll.
    control.query(f'''CREATE TABLE {schema}.activation_observation
        (progress jsonb, rows_exact boolean, receipt jsonb);
        CREATE FUNCTION {schema}.observe_activation() RETURNS trigger
        LANGUAGE plpgsql SET search_path=pg_catalog AS $$
        BEGIN
            INSERT INTO {schema}.activation_observation
            SELECT to_jsonb(p),
                (SELECT count(*)={source_rows} AND count(DISTINCT id)={source_rows}
                    AND bool_and(id BETWEEN 1 AND {source_rows}
                        AND note COLLATE "C" IS NOT DISTINCT FROM {large_note(varied)})
                    FROM {mirror}),
                (SELECT to_jsonb(r) FROM lake_replication.native_receipt({sub}) r)
            FROM {progress} p WHERE p.attempt_id=NEW.attempt_id;
            RETURN NEW;
        END $$;
        CREATE TRIGGER observe_large_activation AFTER INSERT ON {activations} FOR EACH ROW
            WHEN (NEW.subscription_id={sub}) EXECUTE FUNCTION {schema}.observe_activation()''')
    feedback = f'''SELECT jsonb_build_object('active',active,'restart_lsn',restart_lsn,
        'confirmed_flush_lsn',confirmed_flush_lsn) FROM pg_replication_slots WHERE slot_name='{slot}' '''
    before, = map(json.loads, control.query(feedback))
    assert not before['active'] and before['confirmed_flush_lsn'] is not None
    invisible = f'''SELECT to_regclass('{mirror}') IS NULL
        AND NOT EXISTS (SELECT FROM lake_replication.native_receipt({sub}))
        AND NOT EXISTS (SELECT FROM {activations} WHERE subscription_id={sub})'''
    from native_snapshot_resources import SnapshotResources
    with SnapshotResources(conninfo, slot) as sampler:
        control.query(f'SELECT pg_advisory_lock(1818321766,{sub})')
        try:
            dispatch.query('COMMIT')
            blocked = blocked_copier(worker, slot, sub, generation)
            wait_until(control, f'SELECT EXISTS ({blocked})', timeout=120)
            old_attempt, pid, original_boundary, _ = control.query(blocked)[0].split('|')
            checkpoint, = map(json.loads, control.query(f'''SELECT jsonb_build_object(
                'pages', next_chunk, 'rows', staged_rows, 'bytes', staged_bytes, 'key', after_key)
                FROM {progress} WHERE attempt_id={int(old_attempt)}'''))
            assert checkpoint['pages'] == 128 and checkpoint['rows'] == checkpoint['key'] == 128 * page_size
            assert checkpoint['bytes'] > 64 * 1024 * 1024
            assert control.query(invisible) == ['t']
            assert json.loads(control.query(feedback)[0]) == before
            staged_key, unstaged_key = 1, checkpoint['key'] + page_size + 1
            deleted_key, inserted_key, next_key = source_rows, source_rows + 1, source_rows + 2
            changed_keys = control.query(f'''BEGIN;
                UPDATE {source} SET note='retained staged update' WHERE id={staged_key} RETURNING id;
                UPDATE {source} SET note='retained unstaged update' WHERE id={unstaged_key} RETURNING id;
                INSERT INTO {source} VALUES ({inserted_key},'retained insert') RETURNING id;
                DELETE FROM {source} WHERE id={deleted_key} RETURNING id;
                COMMIT''')
            assert changed_keys == list(map(str, (staged_key, unstaged_key, inserted_key, deleted_key)))
            pending, = map(json.loads, control.query(feedback))
            assert pending == before
            assert control.query(invisible) == ['t']
            assert control.query(f'''SELECT pg_terminate_backend(copier_pid,5000)
                FROM ({blocked}) b WHERE copier_pid={int(pid)}''') == ['t']
        finally:
            control.query(f'SELECT pg_advisory_unlock(1818321766,{sub})')
        # Drive more commits from observed durable pages, independent of copy speed.
        writes = []
        schedule = [('next_chunk', n) for n in range(140, 220, 10)]
        schedule.extend(('verified_next_chunk', n) for n in range(12, 204, 16))
        for column, threshold in schedule:
            state = f'SELECT {column} FROM {progress} WHERE attempt_id={int(old_attempt)}'
            wait_until(control, f'SELECT ({state}) >= {threshold}', timeout=120)
            pages, = map(int, control.query(state))
            key = 10 + 128 * len(writes)
            assert control.query(f'''WITH changed AS (
                UPDATE {source} SET note=reverse(note) WHERE id>={key} AND id<{key + 128} RETURNING id)
                SELECT count(*) FROM changed''') == ['128']
            assert json.loads(control.query(feedback)[0]) == before
            writes.append(dict(counter=column, pages=pages, key=key))
        wait_until(control, f'''SELECT activated AND released_at IS NOT NULL AND dispatch_verified_at>=released_at
            FROM {keepers} WHERE attempt_id={int(old_attempt)}''', timeout=240)
    resources = sampler.summary()
    epoch, replacement = map(int, control.query(f'''SELECT copier_epoch,copier_pid FROM {keepers}
        WHERE attempt_id={int(old_attempt)}''')[0].split('|'))
    assert epoch == 2 and replacement != int(pid)
    receipt, = map(json.loads, control.query(f'''SELECT to_jsonb(a) FROM {activations} a
        WHERE subscription_id={sub}'''))
    observation, = map(json.loads, control.query(f'SELECT to_jsonb(o) FROM {schema}.activation_observation o'))
    copy = observation['progress']
    assert observation['rows_exact']
    attempt = receipt['attempt_id']
    target_oid, = map(int, control.query(f"SELECT '{mirror}'::regclass::oid"))
    position = receipt['published_lsn']
    copied_rows, copied_bytes = receipt['copied_rows'], receipt['copied_bytes']
    assert receipt['generation'] == generation and receipt['slot_name'] == slot
    assert copy['attempt_id'] == attempt and int(receipt['target_relation']) == target_oid
    assert receipt['replay_lsn'] == position == original_boundary and attempt == int(old_attempt)
    assert copy['verified'] and copy['staged_rows'] == copy['verified_rows'] == copied_rows == source_rows
    assert copy['staged_bytes'] == copy['verified_bytes'] == copied_bytes == 128 * 1024 * 1024
    assert (copy['max_rows'], copy['max_encoded_bytes']) == (copied_rows, copied_bytes)
    staged_chunks, verified_chunks = copy['next_chunk'], copy['verified_next_chunk']
    assert staged_chunks == verified_chunks == (source_rows + page_size - 1) // page_size
    managed_receipt = observation['receipt']
    assert managed_receipt == dict(published_lsn=position, replay_floor=position, commits=0, publications=0)

    exact_rows = f'''WITH source_rows AS MATERIALIZED (SELECT id, note COLLATE "C" FROM {source}),
        mirror_rows AS MATERIALIZED (SELECT id, note COLLATE "C" FROM {mirror})
        SELECT NOT EXISTS (
        (TABLE source_rows EXCEPT ALL TABLE mirror_rows)
        UNION ALL
        (TABLE mirror_rows EXCEPT ALL TABLE source_rows))'''
    cdc = wait_for_cdc(control, slot, 1 + len(writes), position)
    assert cdc['generation'] == generation and 1 <= cdc['publications'] <= cdc['commits']
    assert control.query(exact_rows, timeout=90) == ['t']
    retained_rows, = map(int, control.query(f'SELECT count(*) FROM {mirror}'))
    assert retained_rows == source_rows
    control.query(f"INSERT INTO {source} VALUES ({next_key},'after large activation')")
    continued = wait_for_cdc(control, slot, 2 + len(writes), cdc['published_lsn'])
    assert continued['generation'] == generation and continued['publications'] == cdc['publications'] + 1
    assert control.query(exact_rows, timeout=90) == ['t']
    assert control.query(f"SELECT '{mirror}'::regclass::oid") == [str(target_oid)]
    final_rows, = map(int, control.query(f'SELECT count(*) FROM {mirror}'))
    assert final_rows == source_rows + 1
    return dict(resources=resources, concurrent_writes=writes, rows_per_update=128,
                varied=varied, compression=compression,
                checkpoint=checkpoint, killed_pid=int(pid), replacement_pid=replacement, copier_epoch=epoch,
                page_size=page_size, source_rows=source_rows, source_bytes=source_bytes,
                copied_rows=copied_rows, copied_bytes=copied_bytes, staged_chunks=staged_chunks,
                verified_chunks=verified_chunks, attempt_id=attempt, generation=generation,
                target_oid=target_oid, boundary=position, activation_rows_exact=observation['rows_exact'],
                activation_receipt=managed_receipt, retained_slot_before=before, retained_slot_pending=pending,
                retained_changes=dict(staged_update=staged_key, unstaged_update=unstaged_key,
                                      insert=inserted_key, delete=deleted_key),
                cdc=cdc, retained_rows=retained_rows, continued=continued, final_rows=final_rows)


def verify_final_retry(control, dispatch, schema, worker, slot, sub, generation, source, mirror):
    scope = f'lake_direct_{sub}'
    install_test_calls(control, scope, worker)
    # Nontransactional count survives each rejected initializer. The last
    # invocation commits real activation but the caller receives an invalid OID.
    control.query(f'''CREATE SEQUENCE {schema}.starts;
        CREATE FUNCTION {scope}.keeper_page_size() RETURNS integer
        LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
        BEGIN
            IF nextval('{schema}.starts') <= 8 THEN
                RAISE EXCEPTION 'fixture initializer failure';
            END IF;
            RETURN 2;
        END $$;
        REVOKE ALL ON FUNCTION {scope}.keeper_page_size() FROM PUBLIC;
        GRANT EXECUTE ON FUNCTION {scope}.keeper_page_size() TO {worker};
        CREATE OR REPLACE FUNCTION {scope}.activate_native_snapshot(bigint,bigint,bigint,oid)
        RETURNS oid LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
        BEGIN
            PERFORM lake_replication.activate_native_snapshot($1,$2,$3,$4);
            RETURN 0::oid;
        END $$''')
    dispatch.query('COMMIT')
    wait_until(control, f'''SELECT total_failures=8 AND supervisor_pid>1
        FROM lake_replication.service_status WHERE subscription_id={sub}''', timeout=155)
    supervisor, = control.query(f'SELECT supervisor_pid FROM lake_replication.service_status WHERE subscription_id={sub}')
    assert control.query(f"SELECT to_regclass('{mirror}') IS NULL") == ['t']
    wait_until(control, f'''SELECT activated AND released_at IS NOT NULL AND dispatch_verified_at>=released_at
        FROM lake_replication.native_snapshot_keepers WHERE subscription_id={sub}''', timeout=65)
    attempt, boundary, target = control.query(f'''SELECT attempt_id,published_lsn,target_relation
        FROM lake_replication.native_snapshot_activations WHERE subscription_id={sub} AND generation={generation}
        AND slot_name='{slot}' AND target_relation='{mirror}'::regclass''')[0].split('|')
    assert control.query(f'SELECT last_value FROM {schema}.starts') == ['9']
    assert control.query(f'SELECT count(*) FROM {mirror}') == ['3']
    control.query(f"INSERT INTO {source} VALUES (2,'after final retry')")
    continued = wait_for_cdc(control, slot, 1, boundary)
    assert continued['generation'] == generation
    assert control.query(f'''SELECT NOT EXISTS ((TABLE {source} EXCEPT ALL TABLE {mirror})
        UNION ALL (TABLE {mirror} EXCEPT ALL TABLE {source}))''') == ['t']
    assert control.query(f'''SELECT s.supervisor_pid={int(supervisor)} AND s.total_failures=8
        AND l.native_failure IS NULL FROM lake_replication.service_status s
        JOIN lake_replication.worker_launch_config l USING (subscription_id) WHERE s.subscription_id={sub}''') == ['t']
    return dict(attempt_id=int(attempt), generation=generation, supervisor_pid=int(supervisor),
                starts=9, reported_failures=8, target_oid=int(target), boundary=boundary, continued=continued)


def exercise(conninfo, automatic=False, abandon=False, worker_mode=False, initializer_crash=False, large_worker=False,
             activation_crash=False, final_retry=False, supervisor_crash=False, *, multi_worker=False, typed_worker=False):
    varied = large_worker == 'varied'
    if not __debug__:
        raise RuntimeError('snapshot verification requires Python assertions')
    if (initializer_crash or activation_crash or supervisor_crash) and not (
            hasattr(os, 'pidfd_open') and hasattr(signal, 'pidfd_send_signal')):
        raise RuntimeError('process crash verification requires Linux procfs and pidfd support')
    psql = ['psql', '-XAtqw', '-v', 'ON_ERROR_STOP=1', '-v', 'VERBOSITY=verbose', '--dbname']
    ordinary = psql + [conninfo + ' replication=false']
    replicating = psql + [conninfo + ' replication=database application_name=lake_direct_snapshot_owner']
    schema = 'native_act_' + uuid.uuid4().hex[:12]
    source, namespace = f'{schema}.source_rows', schema + '_mirror'
    mirror = f'{namespace}.source_rows'
    second_source, second_mirror = f'{schema}.second_rows', f'{namespace}.second_rows'
    published_sources = f'{source}, {second_source}' if multi_worker else source
    publication, slot, worker = (schema + '_' + suffix for suffix in ('pub', 'retained', 'worker'))

    with ExitStack() as connections:
        def open_session(args):
            session = Session(args)
            connections.callback(session.close)
            return session

        control = open_session(ordinary)
        database, port, login = control.query('SELECT current_database(); SHOW port; SELECT current_user')
        local = (f'host=127.0.0.1 port={int(port)} dbname={escaped_conninfo(database)} '
                 f'user={escaped_conninfo(login)} sslmode=disable')
        # Take over dispatch in this disposable database before registering
        # the fixture subscription. The launcher is registered at install.
        if control.query('SELECT EXISTS (SELECT FROM lake_replication.subscriptions)') != ['f']:
            raise RuntimeError('the installed activation fixture requires an empty disposable database')
        credentials = connections.enter_context(tempfile.NamedTemporaryFile(mode='w', dir='/tmp'))
        print(f'LAKE_DESTINATION_USER={worker}', 'LAKE_DESTINATION_TLS_MODE=disable',
              sep=chr(10), file=credentials, flush=True)
        if large_worker or not (worker_mode or multi_worker or typed_worker or initializer_crash or activation_crash
                                or supervisor_crash or automatic or abandon):
            assert control.query('SELECT min_data_free_bytes IS NULL AND min_wal_free_bytes IS NULL '
                                 'AND max_keeper_retained_wal_bytes IS NULL FROM lake_replication.native_snapshot_limits') == ['t']
        dispatch = open_session(ordinary)
        attempt = None
        sub = None
        with ExitStack() as active:
            def live_session(args):
                session = Session(args)
                active.callback(session.close)
                return session

            try:
                columns = 'id bigint PRIMARY KEY,note text'
                rows = "VALUES (-9223372036854775808,'original'),(0,NULL),(9223372036854775807,'café')"
                if typed_worker:
                    columns = 'id integer PRIMARY KEY,flag boolean,count32 integer,count16 smallint,t text'
                    rows = 'VALUES ' + ','.join(TYPED_WORKER_ROWS)
                elif large_worker:
                    # JSONB row fields plus two array delimiter bytes per row
                    # consume 6,888,895 bytes. Fill the remaining 127,328,833.
                    rows = f"""SELECT id, {large_note(varied)}
                        FROM generate_series(1, {LARGE_WORKER_ROWS}) AS series(id)"""
                second_heap = f'''CREATE TABLE {second_source} (id bigint PRIMARY KEY,note text);
                    INSERT INTO {second_source} VALUES
                    (10,'second original'),(20,'to be removed'),(30,'déjà vu'),(40,NULL),(50,'last');''' if multi_worker else ''
                control.query(f'''CREATE ROLE {worker} LOGIN;
                    CREATE SCHEMA {schema};
                    CREATE SCHEMA {namespace};
                    CREATE TABLE {source} ({columns});
                    INSERT INTO {source} {rows};
                    {second_heap}
                    CREATE PUBLICATION {publication} FOR TABLE {published_sources};
                    GRANT USAGE ON SCHEMA {schema} TO {worker};
                    GRANT SELECT ON {published_sources} TO {worker};
                    BEGIN;
                    CREATE SUBSCRIPTION {slot} CONNECTION {sql_literal(local)}
                    PUBLICATION {publication} WITH (lake_target='iceberg',lake_publication_mode='native',
                        lake_native_worker='{worker}',lake_target_schema='{namespace}',
                        lake_credential_file='{credentials.name}');
                    ALTER SUBSCRIPTION {slot} DISABLE;
                    COMMIT''', timeout=90 if large_worker else 30)
                sub, = map(int, control.query(f'''SELECT subscription_id FROM lake_replication.native_registration
                    WHERE slot_name='{slot}' AND NOT running'''))
                control.query(f"SELECT pg_create_logical_replication_slot('{slot}','pgoutput')")
                # The launcher's first operation takes RowExclusiveLock here.
                # Pause only this disposable database until cleanup is durable.
                dispatch.query("BEGIN; SET LOCAL lock_timeout='5s'; LOCK TABLE lake_replication.subscriptions IN SHARE MODE")
                control.query(f'''UPDATE lake_replication.native_registration SET slot_state='ready' WHERE subscription_id={sub};
                    SELECT lake_replication.install_native_control({sub});
                    UPDATE lake_replication.native_registration SET control_namespace='lake_direct_{sub}'::regnamespace
                    WHERE subscription_id={sub};
                    UPDATE lake_replication.service_status SET desired_state='running' WHERE subscription_id={sub};
                    UPDATE lake_replication.worker_launch_config SET desired_state='running',
                        config_generation=config_generation+1 WHERE subscription_id={sub}''')
                generation, = map(int, control.query(f'SELECT generation FROM lake_replication.native_registration'
                                                    f' WHERE subscription_id={sub} AND running'))
                assert control.query(f'''SELECT NOT has_function_privilege('{worker}',
                    'lake_replication.activate_native_snapshot(bigint,bigint,bigint,oid)','EXECUTE')''') == ['t']
                if large_worker:
                    result = verify_large_worker_keeper(conninfo, control, dispatch, schema, worker, slot, sub, generation,
                                                        source, mirror, varied=varied)
                    attempt = result['attempt_id']
                    return result
                if final_retry:
                    result = verify_final_retry(control, dispatch, schema, worker, slot, sub, generation, source, mirror)
                    attempt = result['attempt_id']
                    return result
                if multi_worker:
                    result = verify_multi_worker_keeper(control, dispatch, schema, worker, slot, sub, generation,
                                                        (source, second_source), (mirror, second_mirror))
                    attempt = result['attempt_id']
                    return result
                if typed_worker:
                    result = verify_typed_worker_keeper(control, dispatch, schema, worker, slot, sub, generation,
                                                        source, mirror)
                    attempt = result['attempt_id']
                    return result
                if worker_mode or initializer_crash or activation_crash or supervisor_crash:
                    result = verify_worker_keeper(control, dispatch, schema, worker, slot, sub, generation, source, mirror,
                                                  initializer_crash=initializer_crash, activation_crash=activation_crash,
                                                  supervisor_crash=supervisor_crash)
                    attempt = result['attempt_id']
                    return result
                install_test_calls(control, schema, worker)
                worker_conninfo = conninfo + f' replication=false user={worker}'
                worker_args = psql + [worker_conninfo]
                controller_login, copier, guard = (live_session(worker_args) for _ in range(3))
                exporter = live_session(replicating)
                guard_pid, = map(int, guard.query(f'BEGIN READ ONLY; LOCK TABLE {source} IN ACCESS SHARE MODE;'
                                                 'SELECT pg_backend_pid()'))
                exporter_pid, = map(int, exporter.query('SELECT pg_backend_pid()'))
                feedback = f'''SELECT jsonb_build_object('restart_lsn',restart_lsn,
                    'confirmed_flush_lsn',confirmed_flush_lsn,'active',active)
                    FROM pg_replication_slots WHERE slot_name='{slot}' '''
                if abandon:
                    # Dropping and recreating this name discards the statistics
                    # reset timestamp. Normal feedback can advance both LSNs.
                    control.query(f"SELECT pg_stat_reset_replication_slot('{slot}')")
                    feedback = f'''SELECT s.state || jsonb_build_object('stats_reset',r.stats_reset)
                        FROM ({feedback}) s(state)
                        CROSS JOIN pg_stat_replication_slots r WHERE r.slot_name='{slot}' '''
                before, = map(json.loads, control.query(feedback))
                if abandon:
                    assert before['stats_reset'] is not None
                source_oid, = map(int, control.query(f"SELECT '{source}'::regclass::oid"))
                attempt, temporary = controller_login.query(f'''SELECT * FROM {schema}.admit_native_snapshot_keeper(
                    {sub},{generation},{guard_pid},{source_oid},{exporter_pid},10,4096)''')[0].split('|')
                attempt = int(attempt)
                position, snapshot = export_snapshot(exporter, temporary)
                args = f'{sub},{generation},{attempt}'
                assert controller_login.query(f'''SELECT {schema}.check_native_snapshot_keeper(
                    {args},'{snapshot}','{position}',NULL)''') == ['t']
                control.query(f"UPDATE {source} SET note='later'; INSERT INTO {source} VALUES (1,'later')")
                read_rows = f'SELECT jsonb_agg(to_jsonb(s) ORDER BY id) FROM {source} s'
                control.query(f"UPDATE {source} SET note='retained' WHERE id=0")
                activate = f'{schema}.activate_native_snapshot({args},{source_oid})'
                refuse(copier, activate, '55000')

                def page(reader, after, size):
                    where = '' if after is None else f'WHERE id>{sql_key(after)}'
                    rows, = reader.query(f'''SELECT coalesce(jsonb_agg(to_jsonb(p) ORDER BY id),'[]'::jsonb)
                        FROM (SELECT * FROM ONLY {source} {where} ORDER BY id LIMIT {size + 1}) p''')
                    values = json.loads(rows)
                    return values[:size], len(values) <= size

                def payload(values):
                    return sql_literal(json.dumps(values, ensure_ascii=False))

                invisible = f'''SELECT to_regclass('{mirror}') IS NULL
                    AND NOT EXISTS (SELECT FROM lake_replication.native_receipt({sub}))
                    AND NOT EXISTS (SELECT FROM lake_replication.native_snapshot_activations WHERE attempt_id={attempt})
                    AND NOT EXISTS (SELECT FROM lake_replication.native_target_identity WHERE subscription_id={sub})'''

                pressure_refusals = []
                def under_pressure(session, operation, policy, phase):
                    control.query(f'SELECT lake_replication.{policy}')
                    try:
                        refuse(session, operation, '53000')
                        assert control.query(invisible) == ['t']
                        assert json.loads(control.query(feedback)[0]) == before
                        pressure_refusals.append(phase)
                    finally:
                        control.query('SELECT lake_replication.set_native_filesystem_limits(NULL,NULL); '
                                      'SELECT lake_replication.set_native_keeper_wal_limit(NULL)')

                # Replace the first copier and its imported reader after a committed page.
                # The next attachment must discover the boundary from PostgreSQL.
                epoch = 0
                resumes = []
                while True:
                    pid, started = copier.query('''SELECT pid,backend_start FROM pg_stat_activity
                        WHERE pid=pg_backend_pid()''')[0].split('|')
                    claimed, = controller_login.query(f'''SELECT {schema}.attach_native_snapshot_copier(
                        {args},{epoch},{int(pid)},{sql_literal(started)})''')
                    epoch += 1
                    assert int(claimed) == epoch
                    reader = live_session(worker_args)
                    reader.query(import_sql(snapshot))
                    while True:
                        state, = map(json.loads, copier.query(f'''SELECT to_jsonb(p)
                            FROM lake_replication.native_snapshot_copier_progress({args},{epoch},{source_oid}) p'''))
                        assert state['snapshot_name'] == snapshot and state['key_column'] == 'id'
                        if state['complete']:
                            break
                        chunk, after = state['next_chunk'], state['after_key']
                        if epoch > 1 and not resumes:
                            resumes.append([epoch, chunk, after])
                        values, terminal = page(reader, after, 2)
                        stage = f'''lake_replication.stage_native_snapshot_chunk(
                            {args},{epoch},{source_oid},{chunk},{sql_key(after)},{payload(values)},{terminal})'''
                        if epoch == 2 and not automatic:
                            under_pressure(copier, stage, 'set_native_filesystem_limits(9223372036854775807,NULL)',
                                           'data during staging')
                            under_pressure(copier, stage, 'set_native_keeper_wal_limit(0)', 'retained WAL during staging')
                        assert copier.query(f'SELECT {stage}') == ['t']
                        if epoch == 1:
                            assert not terminal
                            assert control.query(f'SELECT pg_terminate_backend({int(pid)},5000)') == ['t']
                            break
                    reader.close()
                    if abandon:
                        dispatch.query('COMMIT')
                        wait_for_supervisor_polls(control, worker)
                        return verify_abandoned_keeper(control, feedback, before, slot, sub, generation,
                                                       attempt, temporary, position, guard_pid, exporter_pid,
                                                       source_oid, source, mirror, invisible, dispatch, worker)
                    if epoch > 1:
                        break
                    copier = live_session(worker_args)
                assert resumes == [[2, 1, 0]]
                refuse(copier, activate, '55000')

                # Each replacement verifier imports the original snapshot and
                # independently discovers its next receipt, including exhaustion.
                verified_rows = []
                verified_pages = []
                while True:
                    state, = map(json.loads, controller_login.query(f'''SELECT to_jsonb(p)
                        FROM {schema}.native_snapshot_verifier_progress({args},{source_oid}) p'''))
                    assert state['snapshot_name'] == snapshot and state['consistent_lsn'] == position
                    if state['verified']:
                        break
                    chunk, after = state['next_chunk'], state['after_key']
                    verifier = live_session(ordinary)
                    verifier.query(import_sql(snapshot))
                    values, terminal = page(verifier, after, state['row_count'])
                    verifier.close()
                    assert terminal == state['terminal'] and len(values) == state['row_count']
                    verify = f'''{schema}.verify_native_snapshot_chunk(
                        {args},{source_oid},{chunk},{sql_key(after)},{payload(values)})'''
                    if chunk == 1 and not automatic:
                        under_pressure(controller_login, verify, 'set_native_filesystem_limits(NULL,9223372036854775807)',
                                       'WAL filesystem during verification')
                    assert controller_login.query(f'SELECT {verify}') == ['t']
                    verified_pages.append([chunk, after, terminal])
                    verified_rows.extend(values)
                assert verified_pages == [[0, None, False], [1, 0, True]]
                progress, = map(json.loads, control.query(f'''SELECT jsonb_build_object(
                    'staged_rows',staged_rows,'staged_bytes',staged_bytes,
                    'verified_rows',verified_rows,'verified_bytes',verified_bytes,
                    'staged_chunks',next_chunk,'verified_chunks',verified_next_chunk,'verified',verified)
                    FROM lake_replication.native_snapshot_copy_progress
                    WHERE attempt_id={attempt} AND source_relation={source_oid}'''))
                assert progress['staged_rows'] == progress['verified_rows'] == 3
                assert progress['staged_chunks'] == progress['verified_chunks'] == 2
                assert progress['verified'] and progress['staged_bytes'] == progress['verified_bytes'] > 0

                if not automatic:
                    # Introduce pressure only after the Iceberg write and receipt.
                    # The refusal rolls back the policy change with the activation.
                    control.query(f'''CREATE FUNCTION {schema}.raise_pressure() RETURNS trigger LANGUAGE plpgsql
                        SET search_path=pg_catalog AS $$ BEGIN
                            PERFORM lake_replication.set_native_keeper_wal_limit(0);
                            RETURN NEW;
                        END $$;
                        CREATE TRIGGER keeper_pressure AFTER INSERT ON lake_replication.native_snapshot_activations
                            FOR EACH ROW WHEN (NEW.attempt_id={attempt}) EXECUTE FUNCTION {schema}.raise_pressure()''')
                    refuse(copier, activate, '53000')
                    assert control.query(invisible) == ['t']
                    assert json.loads(control.query(feedback)[0]) == before
                    pressure_refusals.append('retained WAL after activation write')
                    control.query('DROP TRIGGER keeper_pressure ON lake_replication.native_snapshot_activations')

                copier.query('BEGIN; SET LOCAL synchronous_commit=on')
                assert int(copier.query(f'SELECT {activate}')[0]) > 0
                assert control.query(invisible) == ['t']
                copier.query('ROLLBACK')
                assert control.query(invisible) == ['t']

                # No commit response is consumed. Observe the result using a
                # different session and compare the exact exported values.
                subprocess.run(worker_args, input=f'BEGIN; SET LOCAL synchronous_commit=on; SELECT {activate}; COMMIT;',
                               check=True, text=True, stdout=subprocess.DEVNULL, timeout=30)
                receipt_query = f'''SELECT jsonb_build_object(
                    'attempt_id',attempt_id,'subscription_id',subscription_id,'generation',generation,
                    'source_oid',source_relation::bigint,'target_oid',target_relation::bigint,
                    'published_lsn',published_lsn,'replay_lsn',replay_lsn,
                    'copied_rows',copied_rows,'copied_bytes',copied_bytes,'slot_name',slot_name)
                    FROM lake_replication.native_snapshot_activations WHERE subscription_id={sub}'''
                receipt, = map(json.loads, control.query(receipt_query))
                target_oid, = map(int, control.query(f"SELECT '{mirror}'::regclass::oid"))
                assert receipt == dict(attempt_id=attempt, subscription_id=sub, generation=generation,
                                      source_oid=source_oid, target_oid=target_oid, published_lsn=position,
                                      replay_lsn=position, copied_rows=3, copied_bytes=progress['verified_bytes'],
                                      slot_name=slot)
                rows, = map(json.loads, control.query(f'SELECT jsonb_agg(to_jsonb(t) ORDER BY id) FROM {mirror} t'))
                assert rows == verified_rows
                managed, = map(json.loads, control.query(f'''SELECT to_jsonb(r)
                    FROM lake_replication.native_receipt({sub}) r'''))
                assert [managed[key] for key in ('published_lsn', 'replay_floor', 'commits', 'publications')] == [
                    position, position, 0, 0,
                ]
                assert control.query(f'''SELECT status FROM lake_replication.native_schema_status({sub})''') == ['unchanged']
                after_commit, = map(json.loads, control.query(feedback))
                assert after_commit == before
                refuse(copier, activate, '55000')
                reconcile = f'SELECT lake_replication.reconcile_native_snapshot_keeper({sub},{attempt})'
                recover = f'lake_replication.verify_native_snapshot_activation({args},{source_oid})'
                refuse(copier, recover, '42501')
                refuse(control, recover, '55000')
                assert control.query(reconcile) == ['f']
                control.query(f"""REVOKE EXECUTE ON FUNCTION lake_replication.native_snapshot_copier_progress(
                    bigint,bigint,bigint,bigint,oid) FROM {worker}""")
                control.query(f"""REVOKE EXECUTE ON FUNCTION lake_replication.stage_native_snapshot_chunk(
                    bigint,bigint,bigint,bigint,oid,bigint,bigint,jsonb,boolean) FROM {worker}""")
                if automatic:
                    # Let the real supervisor see the committed activation
                    # with both keeper backends still alive.
                    dispatch.query('COMMIT')
                    wait_for_supervisor_polls(control, worker)
                    pending, = map(json.loads, control.query(feedback))
                    assert pending == before
                    assert control.query(f"""SELECT released_at IS NULL AND dispatch_verified_at IS NULL
                        FROM lake_replication.native_snapshot_keepers WHERE attempt_id={attempt}""") == ['t']
                    active.close()
                    wait_until(control, f"""SELECT released_at IS NOT NULL AND dispatch_verified_at>=released_at
                        FROM lake_replication.native_snapshot_keepers WHERE attempt_id={attempt}""")
                    assert control.query(f"""SELECT NOT EXISTS (SELECT FROM lake_replication.native_snapshot_status
                        WHERE attempt_id={attempt}) AND to_regclass('lake_replication.native_snapshot_stage_{attempt}') IS NULL""") == ['t']
                    assert control.query(reconcile) == ['t']
                    replay = wait_for_cdc(control, slot, 3, position)
                    control.query(f'ALTER SUBSCRIPTION {slot} DISABLE')
                    wait_until(control, f"SELECT NOT active FROM pg_replication_slots WHERE slot_name='{slot}'")
                    control.query(f"INSERT INTO {source} VALUES (2,'during stop')")
                    control.query(f'ALTER SUBSCRIPTION {slot} ENABLE')
                    resumed = wait_for_cdc(control, slot, 4, replay['published_lsn'])
                    assert resumed['generation'] > generation
                    assert control.query(f"SELECT '{mirror}'::regclass::oid") == [str(target_oid)]
                    assert control.query(read_rows) == control.query(read_rows.replace(source, mirror))
                    assert json.loads(control.query(receipt_query)[0]) == receipt
                    return dict(pending=pending, before=before, replay=replay, resumed=resumed,
                                generation=generation, receipt=receipt, target_oid=target_oid)
                active.close()
                # Keep the launcher paused. Faults and service diagnostics are
                # visible in the transaction, then rolled back together.
                cleanup_refusals = []
                for fault in (
                    f'DELETE FROM lake_replication.native_snapshot_copy_progress WHERE attempt_id={attempt}',
                    f'DELETE FROM lake_replication.native_snapshot_activations WHERE attempt_id={attempt}',
                    f'ALTER TABLE lake_replication.native_snapshot_stage_{attempt} DISABLE TRIGGER native_snapshot_sealed_stage',
                ):
                    response = control.query(f"""BEGIN; {fault};
                        SET LOCAL SESSION AUTHORIZATION {worker};
                        SELECT count(*) FROM lake_replication.prepare_native_worker({sub},{generation});
                        RESET SESSION AUTHORIZATION;
                        SELECT native_failure, EXISTS (
                            SELECT FROM lake_replication.native_snapshot_reservations WHERE attempt_id={attempt}),
                            to_regclass('lake_replication.native_snapshot_stage_{attempt}') IS NOT NULL
                        FROM lake_replication.worker_launch_config WHERE subscription_id={sub};
                        ROLLBACK""")
                    assert response == ['0', 'invalid_control|t|t'], response
                    cleanup_refusals.append(response[1])
                assert json.loads(control.query(feedback)[0]) == before
                assert control.query(reconcile) == ['t']
                assert control.query(reconcile) == ['t']
                assert control.query(f'''SELECT NOT EXISTS (SELECT FROM lake_replication.native_snapshot_status
                    WHERE attempt_id={attempt}) AND to_regclass('lake_replication.native_snapshot_stage_{attempt}') IS NULL''') == ['t']
                after_release, = map(json.loads, control.query(feedback))
                released_receipt, = map(json.loads, control.query(receipt_query))
                assert after_release == before
                assert released_receipt == receipt
                # The recovery decision must work on a fresh connection without
                # trusting the activating session or its lost commit response.
                recovery = open_session(ordinary)
                refuse(recovery, f'lake_replication.verify_native_snapshot_activation('
                       f'{sub},{generation + 1},{attempt},{source_oid})', '55000')
                refuse(recovery, f'lake_replication.verify_native_snapshot_activation('
                       f'{sub},{generation},{attempt + 1},{source_oid})', '55000')
                recovery.query(f'BEGIN; UPDATE lake_direct_{sub}.snapshot_state SET rows_copied=rows_copied+1')
                refuse(recovery, recover, '55000')
                recovery.query('ROLLBACK')
                # Exercise the same authenticated admission call used by the
                # supervisor. Roll back the fixture faults and their launch fences.
                denied = []
                for fault, reason in (
                    (f'DELETE FROM lake_replication.native_snapshot_activations WHERE attempt_id={attempt}',
                     'incomplete_activation'),
                    (f'UPDATE lake_direct_{sub}.snapshot_state SET input_bytes=input_bytes+1', 'invalid_control'),
                    (f"UPDATE lake_direct_{sub}.stream SET commits=1,publications=1,last_digest='unverified',"
                     "published_lsn=published_lsn+1::numeric,replay_lsn=replay_lsn+1::numeric", 'invalid_control'),
                ):
                    response = recovery.query(f"""BEGIN; {fault};
                        SET LOCAL SESSION AUTHORIZATION {worker};
                        SELECT count(*) FROM lake_replication.prepare_native_worker({sub},{generation});
                        RESET SESSION AUTHORIZATION;
                        SELECT native_failure FROM lake_replication.worker_launch_config WHERE subscription_id={sub};
                        ROLLBACK""")
                    assert response == ['0', reason], response
                    denied.append(reason)
                recovered, = map(int, recovery.query(f'SELECT {recover}'))
                assert recovered == target_oid
                assert json.loads(control.query(feedback)[0]) == before
                # Keep the final registration and DDL fences until dispatch resumes.
                assert dispatch.query(f'SELECT {recover}') == [str(recovered)]
                dispatch.query('COMMIT')
                replay = wait_for_cdc(control, slot, 3, position)
                control.query(f"INSERT INTO {source} VALUES (2,'after activation')")
                continued = wait_for_cdc(control, slot, 4, replay['published_lsn'])
                final_rows, = map(json.loads, control.query(
                    f'SELECT jsonb_agg(to_jsonb(t) ORDER BY id) FROM {mirror} t'))
                assert final_rows == json.loads(control.query(read_rows)[0])
                assert replay['generation'] == continued['generation'] == generation
                assert control.query(f"SELECT '{mirror}'::regclass::oid") == [str(target_oid)]
                refuse(recovery, recover, '55000')
                return dict(pressure_refusals=pressure_refusals, cleanup_refusals=cleanup_refusals, denied=denied, recovered_target=recovered, resumes=resumes, verified_pages=verified_pages,
                            replay=replay, continued=continued, final_rows=final_rows, attempt_id=attempt,
                            subscription_id=sub, generation=generation, source_oid=source_oid,
                            target_oid=target_oid, consistent_lsn=position, slot_name=slot, progress=progress,
                            activation_receipt=released_receipt, managed_receipt=managed, mirror_rows=rows,
                            retained_slot_before=before, retained_slot_after_commit=after_commit,
                            retained_slot_after_release=after_release)
            finally:
                if dispatch.process.poll() is None:
                    dispatch.query('ROLLBACK')
                active.close()
                # ON_ERROR_STOP may have closed psql after a failed assertion query.
                if control.process.poll() is not None:
                    control = open_session(ordinary)
                if large_worker:
                    control.query('SELECT lake_replication.set_native_filesystem_limits(NULL,NULL); '
                                  'SELECT lake_replication.set_native_keeper_wal_limit(NULL)')
                if attempt is not None or ((multi_worker or typed_worker) and sub is not None):
                    control.query(f'ALTER SUBSCRIPTION {slot} DISABLE')
                    if attempt is not None:
                        control.query(f'SELECT lake_replication.reconcile_native_snapshot_keeper({sub},{attempt})')
                    else:
                        # An assertion can fail before the verifier returns an attempt ID.
                        wait_until(control, f'''SELECT NOT EXISTS (SELECT FROM lake_replication.native_snapshot_keepers
                            WHERE subscription_id={sub} AND released_at IS NULL) OR NOT EXISTS (
                                SELECT FROM pg_stat_activity WHERE usename='{worker}' AND datname=current_database())''')
                        control.query(f'''SELECT lake_replication.reconcile_native_snapshot_keeper({sub},attempt_id)
                            FROM lake_replication.native_snapshot_keepers
                            WHERE subscription_id={sub} AND released_at IS NULL''')
                cleanup = f'''SELECT format('DROP SUBSCRIPTION %I',subscription_name)
                    FROM lake_replication.subscriptions WHERE subscription_name='{slot}' {chr(92)}gexec
                    DROP SCHEMA IF EXISTS {namespace} CASCADE;
                    DROP SCHEMA IF EXISTS {schema} CASCADE;
                    SELECT format('DROP OWNED BY %I',rolname) FROM pg_roles WHERE rolname='{worker}' {chr(92)}gexec
                    DROP ROLE IF EXISTS {worker};'''
                subprocess.run(ordinary, input=cleanup, text=True, check=True, timeout=30, stdout=subprocess.DEVNULL)
                if multi_worker or (typed_worker and sub is not None):
                    assert control.query(f'''SELECT NOT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name='{slot}')
                        AND to_regnamespace('lake_direct_{sub}') IS NULL
                        AND to_regnamespace('{namespace}') IS NULL AND to_regnamespace('{schema}') IS NULL''') == ['t']


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('conninfo', help='superuser keyword/value libpq connection to a disposable installed primary')
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--automatic', action='store_true', help='let the installed supervisor reconcile and admit the keeper')
    mode.add_argument('--abandon', action='store_true', help='lose the live keeper before activation and verify automatic bootstrap')
    mode.add_argument('--worker', action='store_true', help='let the installed worker resume and activate after copier loss')
    mode.add_argument('--multi-worker', action='store_true',
                      help='resume a two-table keeper copy after copier loss and verify atomic activation and CDC')
    mode.add_argument('--typed-worker', action='store_true',
                      help='verify exact scalar types and values at keeper activation and through CDC')
    mode.add_argument('--varied-worker', dest='large_worker', action='store_const', const='varied',
                      help='use deterministic less compressible notes in the large keeper case')
    mode.add_argument('--large-worker', action='store_true', help='activate a large private keeper copy with the installed worker')
    mode.add_argument('--initializer-crash', action='store_true', help='kill the installed initializer and verify fresh keeper activation')
    mode.add_argument('--final-retry', action='store_true', help='commit activation with an invalid result on the last retry')
    mode.add_argument('--activation-crash', action='store_true', help='kill the installed initializer at the pending activation receipt and verify fresh activation')
    mode.add_argument('--supervisor-crash', action='store_true', help='kill the installed supervisor at the pending activation receipt and verify launcher recovery')
    args = parser.parse_args()
    if args.conninfo.startswith(('postgresql://', 'postgres://')) or '=' not in args.conninfo:
        parser.error('use keyword/value conninfo and keep passwords out of the command line')
    print(json.dumps(exercise(args.conninfo, args.automatic, args.abandon, args.worker, args.initializer_crash,
                              args.large_worker, args.activation_crash, args.final_retry, args.supervisor_crash,
                              multi_worker=args.multi_worker, typed_worker=args.typed_worker)))
