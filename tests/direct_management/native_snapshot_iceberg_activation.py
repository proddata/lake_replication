#!/usr/bin/env python3
"""Private activation of verified snapshot chunks into a reserved local Iceberg target."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import subprocess
import time
import uuid

from native_snapshot_activation import reject_activation
from native_snapshot_chunks import KEYS, read_chunk, sql_literal
from native_snapshot_copier_claim import call_stage, refuse
from native_snapshot_exporter import export_snapshot, import_sql
from native_snapshot_keeper import session, setup
from native_snapshot_page_coverage import (
    verification_boundary, verification_sql, verify_page_statement, verify_remaining,
)


def load_sql(name, **replacements):
    template = Path(__file__).with_name(name).read_text()
    for token, value in replacements.items():
        template = template.replace(f'__{token}__', value)
    return template


def escaped_conninfo(value):
    return "'" + value.replace(chr(92), chr(92) * 2).replace("'", chr(92) + "'") + "'"


def managed_position(control, slot):
    return json.loads(control.query(f'''SELECT to_jsonb(s) FROM (
        SELECT generation,published_lsn,replay_floor,confirmed_flush_lsn,commits,publications,
               service_state,slot_health,slot_active
        FROM lake_replication.native_subscription_status WHERE slot_name='{slot}'
    ) s''')[0])


def wait_for_cdc(control, slot, commits, previous):
    deadline = time.monotonic() + 90
    while True:
        position = managed_position(control, slot)
        if (position['commits'] == commits and position['service_state'] == 'running'
                and position['slot_active'] and position['slot_health'] == 'ready'
                and position['published_lsn'] is not None
                and position['published_lsn'] == position['replay_floor'] == position['confirmed_flush_lsn']):
            if control.query(f"SELECT '{position['published_lsn']}'::pg_lsn > '{previous}'::pg_lsn") != ['t']:
                raise AssertionError(f'CDC did not advance past {previous}: {position}')
            return position
        if (time.monotonic() >= deadline or position['service_state'] == 'error'
                or (position['commits'] or 0) > commits):
            raise AssertionError(f'managed CDC did not reach {commits} original commits: {position}')
        time.sleep(0.2)


def observe_pending_commit(control, scope, sub_id, slot, position, mirror, trusted_snapshot, worker):
    # Hold the first publication after its receipt update, before commit.
    # The controller owns a session lock across ENABLE and releases it even
    # when an observation fails. Only the disposable stream has this trigger.
    control.query(f'''CREATE FUNCTION {scope}.pause_publication() RETURNS trigger
        LANGUAGE plpgsql SET search_path=pg_catalog AS $$
        BEGIN
            PERFORM pg_advisory_xact_lock(1818321765,{sub_id});
            RETURN NULL;
        END $$;
        CREATE CONSTRAINT TRIGGER pause_publication AFTER UPDATE ON lake_direct_{sub_id}.stream
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.commits > OLD.commits)
        EXECUTE FUNCTION {scope}.pause_publication();
        SELECT pg_advisory_lock(1818321765,{sub_id})''')
    try:
        control.query(f'ALTER SUBSCRIPTION {slot} ENABLE')
        # Limit fault injection to the login created for this test and a
        # backend blocked by this connection on the private receipt trigger.
        blocked = f"""SELECT l.pid FROM pg_locks l JOIN pg_stat_activity a USING (pid)
            WHERE l.locktype='advisory' AND l.classid=1818321765 AND l.objid={sub_id}
              AND l.objsubid=2 AND NOT l.granted AND a.usename='{worker}'
              AND pg_backend_pid()=ANY(pg_blocking_pids(l.pid))
              AND l.database=(SELECT oid FROM pg_database WHERE datname=current_database())"""
        observations = []
        for attempt in range(2):
            deadline = time.monotonic() + 30
            while not (waiters := control.query(blocked)):
                if time.monotonic() >= deadline:
                    raise AssertionError(f'no pending publication: {managed_position(control, slot)}')
                time.sleep(0.1)
            pid, = map(int, waiters)
            pending = managed_position(control, slot)
            assert pending['commits'] == pending['publications'] == 0
            assert pending['published_lsn'] == pending['replay_floor'] == position
            assert control.query(f"""SELECT confirmed_flush_lsn <= '{position}'::pg_lsn
                FROM pg_replication_slots WHERE slot_name='{slot}' AND active""") == ['t']
            assert control.query(f'SELECT id,note FROM {mirror} ORDER BY id') == trusted_snapshot
            observations.append(dict(pending, publisher_pid=pid))
            if attempt == 0:
                terminated = control.query(f"""SELECT pg_terminate_backend(pid,5000)
                    FROM ({blocked}) AS waiting WHERE pid={pid}""")
                assert terminated == ['t'], terminated
        return observations
    finally:
        control.query(f'SELECT pg_advisory_unlock(1818321765,{sub_id})')


def exercise(connection, handoff=False):
    if not __debug__:
        raise RuntimeError('snapshot verification requires Python assertions')
    psql = ['psql', '-XAtq', '-v', 'ON_ERROR_STOP=1', '-v', 'VERBOSITY=verbose']
    ordinary = psql + ['--dbname', connection + ' replication=false']
    scope = 'native_ice_' + uuid.uuid4().hex[:12]
    source, target = scope + '.source_rows', scope + '_target'
    slot, temporary, reader = scope + '_slot', scope + '_export', scope + '_reader'
    worker, publication = scope + '_worker', scope + '_pub'
    mirror, staged = target + '.source_rows', scope + '.source_rows_staged'
    replication = psql + ['--dbname', connection + f' replication=database application_name={scope}']
    trusted_snapshot = [f'{key}|original' for key in KEYS]
    attempt = uuid.uuid4().hex
    attempt_literal = sql_literal(attempt)
    credential_file = f'/tmp/{scope}.env'
    credential_created = False

    with ExitStack() as outer:
        control = session(outer, ordinary)
        try:
            setup(control, scope, source)
            db, port, login = control.query('SELECT current_database(); SHOW port; SELECT current_user')
            local_conninfo = (f'host=127.0.0.1 port={int(port)} dbname={escaped_conninfo(db)} '
                              f'user={escaped_conninfo(login)} sslmode=disable')
            if handoff:
                # Run on the database host as its OS user. File creation is
                # exclusive so the disposable credential path cannot be reused.
                fd = os.open(credential_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                credential_created = True
                with os.fdopen(fd, 'w') as credentials:
                    print(f'LAKE_DESTINATION_USER={worker}', 'LAKE_DESTINATION_TLS_MODE=disable',
                          sep=chr(10), file=credentials)
            credential_option = f", lake_credential_file='{credential_file}'" if handoff else ''
            control.query(f'''CREATE ROLE {worker} LOGIN;
                CREATE ROLE {reader} NOLOGIN;
                CREATE SCHEMA {target};
                REVOKE ALL ON SCHEMA {target} FROM PUBLIC;
                GRANT USAGE ON SCHEMA {target} TO {reader};
                CREATE PUBLICATION {publication} FOR TABLE {source};''')
            control.query(f'''BEGIN;
                CREATE SUBSCRIPTION {slot} CONNECTION {sql_literal(local_conninfo)}
                PUBLICATION {publication} WITH (lake_target='iceberg',lake_publication_mode='native',
                    lake_native_worker='{worker}',lake_target_schema='{target}'{credential_option});
                ALTER SUBSCRIPTION {slot} DISABLE;
                COMMIT''')
            sub_id, generation = map(int, control.query(f'''SELECT subscription_id::text||'|'||generation
                FROM lake_replication.native_registration WHERE slot_name='{slot}' AND NOT running''')[0].split('|'))
            # Create the registration's retained slot while the managed
            # service is stopped. Only optional CDC will start the launcher.
            control.query(f"SELECT pg_create_logical_replication_slot('{slot}','pgoutput')")
            control.query(f"UPDATE lake_replication.native_registration SET slot_state='ready' WHERE subscription_id={sub_id}")
            control.query(load_sql('native_snapshot_copier_claim.sql', copy=scope))
            control.query(verification_sql(scope))
            control.query(load_sql('native_snapshot_iceberg_activation.sql', copy=scope, target=target,
                                   slot=slot, reader=reader))
            copier_functions = (f'{scope}.copier_boundary(text,bigint,bigint), '
                                f'{scope}.stage_claimed_chunk(text,bigint,bigint,int,bigint,jsonb)')
            control.query(f'''GRANT USAGE ON SCHEMA {scope} TO {worker};
                GRANT EXECUTE ON FUNCTION {copier_functions} TO {worker}''')
            copier_args = psql + ['--dbname', connection + f' replication=false user={worker}']
            if handoff:
                control.query(load_sql('native_snapshot_iceberg_cdc.sql', copy=scope))
            feedback = f'''SELECT jsonb_build_array(restart_lsn,confirmed_flush_lsn,active,temporary,invalidation_reason)
                FROM pg_replication_slots WHERE slot_name='{slot}' '''
            before = control.query(feedback)
            assert len(before) == 1
            create_stage = f'SELECT {scope}.create_iceberg_stage({attempt_literal},{generation})'
            seal_stage = f"SELECT {scope}.seal_stage({attempt_literal},{generation},'{staged}'::regclass)"
            activation_function = 'activate_for_cdc' if handoff else 'activate_iceberg'
            activate = f'SELECT {scope}.{activation_function}({attempt_literal},{generation})'

            with ExitStack() as connections:
                guard, exporter = session(connections, ordinary), session(connections, replication)
                guard.query(f'BEGIN READ ONLY; LOCK TABLE {source} IN ACCESS SHARE MODE')
                guard_pid, = guard.query('SELECT pg_backend_pid()')
                position, snapshot = export_snapshot(exporter, temporary)
                exporter_pid, = control.query(f'''SELECT pid FROM pg_stat_activity
                    WHERE application_name='{scope}' AND backend_type='walsender' AND datname=current_database()''')
                control.query(f'''SELECT {scope}.register_attempt({attempt_literal},{generation},
                    {int(guard_pid)},{int(exporter_pid)},'{source}'::regclass,'{snapshot}','{position}',
                    '{slot}','{temporary}')''')
                control.query(f"UPDATE {source} SET note='later'")
                control.query(f"INSERT INTO {source} VALUES (8,'later')")

                control.query('BEGIN')
                assert control.query(create_stage) == ['t']
                control.query('ROLLBACK')
                assert control.query(f"SELECT to_regclass('{staged}') IS NULL AND NOT EXISTS (SELECT FROM {scope}.iceberg_stage)") == ['t']
                assert control.query(create_stage) == ['t']
                staged_oid, = control.query(f"SELECT '{staged}'::regclass::oid")

                first = session(connections, copier_args)
                replacement = session(connections, copier_args)
                first_pid, = first.query('SELECT pg_backend_pid()')
                replacement_pid, = replacement.query('SELECT pg_backend_pid()')
                attach = f"SELECT {scope}.attach_copier({attempt_literal},{generation},"
                assert control.query(f"{attach}NULL,'{worker}'::regrole,{int(first_pid)})") == ['1']
                first_boundary = f'SELECT {scope}.copier_boundary({attempt_literal},{generation},1)'
                assert json.loads(first.query(first_boundary)[0]) == [0, None, False, snapshot]
                first_source = session(connections, ordinary)
                first_source.query(import_sql(snapshot))
                statement = call_stage(scope, attempt, 1, 0, None,
                                       read_chunk(first_source, source, None), generation)
                first_source.query('ROLLBACK')
                first.query('BEGIN; SET LOCAL synchronous_commit=on')
                assert first.query(statement) == ['t']
                assert control.query(f'SELECT count(*) FROM {scope}.receipts') == ['0']
                first.query('ROLLBACK')
                assert control.query(f'SELECT count(*) FROM {staged}') == ['0']
                assert first.query(statement) == ['t']
                reject_activation(control, seal_stage, 'snapshot receipts are incomplete')

                assert control.query(f"{attach}1,'{worker}'::regrole,{int(replacement_pid)})") == ['2']
                refuse(first, first_boundary, '42501')
                refuse(first, statement, '42501')
                replacement_boundary = f'SELECT {scope}.copier_boundary({attempt_literal},{generation},2)'
                chunk, after, complete, original_snapshot = json.loads(replacement.query(replacement_boundary)[0])
                assert [chunk, after, complete, original_snapshot] == [1, KEYS[1], False, snapshot]
                second_source = session(connections, ordinary)
                second_source.query(import_sql(original_snapshot))
                for chunk, after in ((1, KEYS[1]), (2, KEYS[-1])):
                    statement = call_stage(scope, attempt, 2, chunk, after,
                                           read_chunk(second_source, source, after), generation)
                    assert replacement.query(statement) == ['t']
                second_source.query('ROLLBACK')
                assert json.loads(replacement.query(replacement_boundary)[0]) == [3, KEYS[-1], True, snapshot]
                assert control.query(f'SELECT count(*) FROM {scope}.staged') == ['0']
                assert control.query(f'SELECT id,note FROM {staged} ORDER BY id') == trusted_snapshot

                assert control.query(seal_stage) == ['t']
                control.query(f'''REVOKE EXECUTE ON FUNCTION {copier_functions} FROM {worker};
                    REVOKE USAGE ON SCHEMA {scope} FROM {worker}''')
                reject_activation(control, activate, 'snapshot verification is incomplete')
                verifier_source = session(connections, ordinary)
                verifier_source.query(import_sql(snapshot))
                check_first = verify_page_statement(scope, attempt, generation, 0, None,
                                                    read_chunk(verifier_source, source, None))
                verifier_source.query('ROLLBACK')
                assert control.query(check_first) == ['t']
                verification_control = session(connections, ordinary)
                chunk, after, end, oid, export_name = verification_boundary(verification_control, scope, attempt)
                assert [chunk, after, end, oid, export_name] == [1, KEYS[1], 3, int(staged_oid), snapshot]
                reject_activation(verification_control, activate, 'snapshot verification is incomplete')
                verifier_replacement = session(connections, ordinary)
                verify_remaining(verification_control, verifier_replacement, scope, source, attempt, generation)

                control.query(f'''CREATE TABLE {scope}.abandoned (id bigint) USING iceberg WITH (catalog='postgres');
                    INSERT INTO {scope}.abandoned VALUES (1)''')
                abandoned_oid, = control.query(f"SELECT '{scope}.abandoned'::regclass::oid")
                control.query(f'DROP FOREIGN TABLE {scope}.abandoned')
                assert control.query(f'''SELECT to_regclass('{scope}.abandoned') IS NULL
                    AND NOT EXISTS (SELECT FROM lake_iceberg.tables_internal
                                    WHERE table_name::oid={int(abandoned_oid)})''') == ['t']
                cleanup_queue, = control.query(f'''SELECT count(*) FROM lake_engine.deletion_queue
                    WHERE table_name::oid={int(abandoned_oid)}''')
                assert control.query(f'''SELECT NOT has_schema_privilege('{reader}','{scope}','USAGE')
                    AND NOT has_table_privilege('{reader}',{int(staged_oid)},'SELECT')''') == ['t']

                invisible = f'''SELECT to_regclass('{mirror}') IS NULL
                    AND NOT EXISTS (SELECT FROM {scope}.iceberg_activation)
                    AND NOT EXISTS (SELECT FROM lake_replication.native_target_identity WHERE subscription_id={sub_id})
                    AND NOT EXISTS (SELECT FROM pg_catalog.iceberg_tables WHERE table_namespace='{target}')'''
                if handoff:
                    invisible += f" AND NOT EXISTS (SELECT FROM lake_replication.native_receipt({sub_id}))"
                observer = session(connections, ordinary)
                consumer = session(connections, ordinary)
                consumer.query(f'SET SESSION AUTHORIZATION {reader}; SET default_transaction_read_only=on')
                reader_hidden = f"SELECT current_user='{reader}' AND to_regclass('{mirror}') IS NULL"
                reject_activation(control, f'SELECT {scope}.{activation_function}({attempt_literal},{generation+1})',
                                  'fixture generation is not current')
                control.query('BEGIN')
                assert control.query(activate) == ['t']
                assert control.query(f"SELECT '{mirror}'::regclass::oid") == [staged_oid]
                assert control.query(f'''SELECT EXISTS (SELECT FROM {scope}.iceberg_activation
                    WHERE attempt={attempt_literal} AND target_oid={int(staged_oid)})''') == ['t']
                if handoff:
                    assert control.query(f'''SELECT published_lsn=replay_floor AND commits=0 AND publications=0
                        FROM lake_replication.native_receipt({sub_id})''') == ['t']
                assert observer.query(invisible) == ['t']
                assert consumer.query(reader_hidden) == ['t']
                control.query('ROLLBACK')
                assert observer.query(invisible) == ['t']
                assert observer.query(f"SELECT '{staged}'::regclass::oid") == [staged_oid]

                # Discard the activating connection's response and reconcile
                # the committed state from an independent observer.
                result = subprocess.run(ordinary, input=f'BEGIN; SET LOCAL synchronous_commit=on; {activate}; COMMIT;',
                                        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, timeout=30)
                recovered = session(connections, ordinary)
                receipt = recovered.query(f'''SELECT jsonb_build_array(attempt,subscription_id,generation,
                    consistent_lsn,target_oid::bigint,row_count,chunk_count) FROM {scope}.iceberg_activation''')
                assert len(receipt) == 1, result.stderr
                assert json.loads(receipt[0]) == [attempt, sub_id, generation, position, int(staged_oid), 4, 3], receipt
                assert consumer.query(f'SELECT id,note FROM {mirror} ORDER BY id') == trusted_snapshot
                assert recovered.query(f"SELECT count(*) FROM {source} WHERE note='later'") == ['5']
                assert recovered.query(f'''SELECT to_regclass('{staged}') IS NULL
                    AND '{mirror}'::regclass::oid={int(staged_oid)}
                    AND EXISTS (SELECT FROM lake_replication.native_target_identity
                                WHERE subscription_id={sub_id} AND target_oid={int(staged_oid)})
                    AND EXISTS (SELECT FROM pg_catalog.iceberg_tables WHERE table_namespace='{target}'
                                AND table_name='source_rows' AND metadata_location IS NOT NULL)''') == ['t']
                if handoff:
                    initial = managed_position(recovered, slot)
                    assert initial['published_lsn'] == initial['replay_floor'] == position
                    assert initial['commits'] == initial['publications'] == 0
                    assert initial['slot_active'] is False and initial['service_state'] == 'stopped'
                    assert recovered.query(f'''SELECT NOT has_schema_privilege('{worker}','{scope}','USAGE')
                        AND NOT has_function_privilege('{worker}',
                            '{scope}.activate_for_cdc(text,bigint)','EXECUTE')
                        AND NOT has_table_privilege('{worker}','lake_direct_{sub_id}.stream','INSERT,UPDATE,DELETE')''') == ['t']
                reject_activation(control, activate, 'Iceberg activation already has a receipt')
                recovered_feedback = recovered.query(feedback)
                assert recovered_feedback == before

            final_rows = trusted_snapshot
            cdc = None
            if handoff:
                # The exporter client has exited. Its backend may still be
                # releasing the temporary slot, so wait for actual removal.
                deadline = time.monotonic() + 5
                while control.query(f"SELECT count(*) FROM pg_replication_slots WHERE slot_name='{temporary}'") != ['0']:
                    if time.monotonic() >= deadline:
                        raise AssertionError('snapshot exporter slot survived client shutdown')
                    time.sleep(0.05)
                pending, retry = observe_pending_commit(
                    control, scope, sub_id, slot, position, mirror, trusted_snapshot, worker)
                caught_up = wait_for_cdc(control, slot, 2, position)
                assert caught_up['generation'] > generation
                compare_rows = f'''SELECT NOT EXISTS ((TABLE {source} EXCEPT ALL TABLE {mirror})
                    UNION ALL (TABLE {mirror} EXCEPT ALL TABLE {source}))'''
                assert control.query(compare_rows) == ['t']
                control.query(f"INSERT INTO {source} VALUES (9,'after enable')")
                finished = wait_for_cdc(control, slot, 3, caught_up['published_lsn'])
                assert control.query(compare_rows) == ['t']
                final_rows = control.query(f'SELECT id,note FROM {mirror} ORDER BY id')
                cdc = dict(initial=initial, pending_commit=pending, pending_retry=retry,
                           replayed_retained_transactions=caught_up, continued=finished)

            # Controller DROP releases the true native claim and slot. Drop the
            # test table afterwards so the native ownership guard stays active.
            control.query(f'DROP SUBSCRIPTION {slot}')
            assert control.query(feedback) == []
            assert control.query(f'SELECT id,note FROM {mirror} ORDER BY id') == final_rows
            assert control.query(f'SELECT NOT EXISTS (SELECT FROM lake_replication.native_target_identity WHERE subscription_id={sub_id})') == ['t']
            print(json.dumps(dict(subscription=sub_id, generation=generation, staging_oid=int(staged_oid),
                                  consistent_lsn=position, retained_slot_before=json.loads(before[0]),
                                  retained_slot_after=json.loads(recovered_feedback[0]),
                                  abandoned_staging_deletion_queue_count=int(cleanup_queue),
                                  receipt=json.loads(receipt[0]), rows=final_rows, managed_cdc=cdc)))
        finally:
            cleanup = f'''SELECT format('DROP SUBSCRIPTION %I',subscription_name)
                FROM lake_replication.subscriptions WHERE subscription_name='{slot}' {chr(92)}gexec
                SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name='{slot}';
                DROP SCHEMA IF EXISTS {target} CASCADE;
                DROP SCHEMA IF EXISTS {scope} CASCADE;
                DROP PUBLICATION IF EXISTS {publication};
                DROP ROLE IF EXISTS {reader};
                SELECT format('DROP OWNED BY %I',rolname) FROM pg_roles WHERE rolname='{worker}' {chr(92)}gexec
                DROP ROLE IF EXISTS {worker};'''
            try:
                subprocess.run(ordinary, input=cleanup, text=True, check=True, timeout=30, stdout=subprocess.DEVNULL)
            finally:
                if credential_created:
                    Path(credential_file).unlink(missing_ok=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('conninfo', help='keyword/value libpq connection for a disposable installed PostgreSQL primary')
    parser.add_argument('--managed-cdc', action='store_true',
                        help='run on the disposable database host as the PostgreSQL OS user with loopback trust')
    args = parser.parse_args()
    if args.conninfo.startswith(('postgresql://', 'postgres://')) or '=' not in args.conninfo:
        parser.error('use keyword/value conninfo and keep passwords out of the command line')
    exercise(args.conninfo, handoff=args.managed_cdc)
    print('Private Iceberg snapshot activation, rollback, ownership and retained feedback checks passed')
