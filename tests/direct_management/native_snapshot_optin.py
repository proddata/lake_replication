#!/usr/bin/env python3
"""Verify launcher-managed resumable snapshot opt-in on an installed primary."""

import argparse
from contextlib import ExitStack
import json
import subprocess
import tempfile
import uuid

from native_snapshot_installed_activation import (
    Session,
    escaped_conninfo,
    sql_literal,
    wait_for_cdc,
    wait_until,
)
from native_snapshot_mixed import compare_current_rows
from native_snapshot_admin import delegated_login
from native_snapshot_reservation import refuse


PAGE_SIZE = 1024
ROW_COUNTS = (PAGE_SIZE + 5, 2 * PAGE_SIZE + 3)
TABLES = ('orders', 'returns')
SCHEMA = 'lake_replication'
KEEPERS = f'{SCHEMA}.native_snapshot_keepers'
ACTIVATIONS = f'{SCHEMA}.native_snapshot_activations'


def reject_statement(psql, statement, code, message):
    result = subprocess.run(psql, input=statement + ';\n', text=True, capture_output=True, timeout=20)
    if result.returncode != 3 or f'{code}:' not in result.stderr or message not in result.stderr:
        raise AssertionError(f'expected {code} and {message!r}, received {result.stderr.splitlines()[0][:170]}')
    return code


def invalid_options(psql, create, namespace):
    return {
        'invalid_mode': reject_statement(psql, create("lake_snapshot_mode='unknown'"),
                                      '22023', 'lake_snapshot_mode must be'),
        'duplicate_mode': reject_statement(psql, create("lake_snapshot_mode='bounded',lake_snapshot_mode='resumable'"),
                                        '42601', 'lake_snapshot_mode may be specified only once'),
        'journaled_mode': reject_statement(psql, create("lake_publication_mode='journaled',lake_snapshot_mode='resumable'"),
                                        '22023', 'lake_snapshot_mode requires native publication mode'),
        'missing_target': reject_statement(psql, create("lake_snapshot_mode='resumable'", namespace + '_missing'),
                                         '3F000', namespace + '_missing'),
        'unauthorized': reject_statement(psql, 'SET ROLE lake_replication_worker;\n' + create("lake_snapshot_mode='resumable'"),
                                      '42501', 'lake_replication_admin'),
    }


def verify_worker_grants(worker_session, worker, scope, sub, generation, attempt, source_oid):
    global_functions = {
        'reserve_native_snapshot': ('bigint,bigint,integer,oid[],integer',
                                    f'{sub},{generation},0,ARRAY[{source_oid}::oid],0'),
        'admit_native_snapshot_keepers': ('bigint,bigint,integer,oid[],integer,bigint,bigint',
                                          f'{sub},{generation},0,ARRAY[{source_oid}::oid],0,250000,134217728'),
        'attach_native_snapshot_copier': ('bigint,bigint,bigint,bigint,integer,timestamptz',
                                          f'{sub},{generation},{attempt},0,0,NULL::timestamptz'),
        'check_native_snapshot_keeper': ('bigint,bigint,bigint,text,pg_lsn,bigint',
                                         f'{sub},{generation},{attempt},NULL::text,NULL::pg_lsn,NULL::bigint'),
        'native_snapshot_copier_progress': ('bigint,bigint,bigint,bigint,oid',
                                            f'{sub},{generation},{attempt},1,{source_oid}::oid'),
        'native_snapshot_verifier_progress': ('bigint,bigint,bigint,oid',
                                              f'{sub},{generation},{attempt},{source_oid}::oid'),
        'stage_native_snapshot_chunk': ('bigint,bigint,bigint,bigint,oid,bigint,bigint,jsonb,boolean',
                                        f"{sub},{generation},{attempt},1,{source_oid}::oid,0,NULL,'[]'::jsonb,true"),
        'activate_native_snapshot': ('bigint,bigint,bigint,oid', f'{sub},{generation},{attempt},{source_oid}::oid'),
        'reconcile_native_snapshot_keeper': ('bigint,bigint', f'{sub},{attempt}'),
    }
    bootstrap_signature = 'name,name,name,pg_lsn,text,text,bigint,bigint,bigint,bigint'
    assert worker_session.query('SELECT session_user,current_user') == [f'{worker}|{worker}']
    assert worker_session.query(f'''SELECT NOT COALESCE(has_function_privilege(
            to_regprocedure('{scope}.bootstrap({bootstrap_signature})'),'EXECUTE'),false)
        AND NOT has_function_privilege('{scope}.bootstrap_internal({bootstrap_signature})','EXECUTE')''') == ['t']
    denied = {}
    for function, (signature, arguments) in global_functions.items():
        assert worker_session.query(f'''SELECT NOT has_function_privilege(
            '{SCHEMA}.{function}({signature})','EXECUTE')''') == ['t'], function
        refuse(worker_session, f'{SCHEMA}.{function}({arguments})', '42501')
        denied[function] = '42501'
    worker_session.query(f'SET lake_replication.native_generation={generation - 1}')
    refuse(worker_session, f'{scope}.keeper_page_size()', '42501')
    worker_session.query(f'SET lake_replication.native_generation={generation}')
    assert worker_session.query(f'SELECT {scope}.keeper_page_size()') == [str(PAGE_SIZE)]

    scoped_denied = {}
    for function in ('check_native_snapshot_keeper', 'native_snapshot_copier_progress'):
        signature, arguments = global_functions[function]
        assert worker_session.query(f'''SELECT has_function_privilege(
            '{scope}.{function}({signature})','EXECUTE')''') == ['t'], function
        remaining = arguments.split(',', 1)[1]
        refuse(worker_session, f'{scope}.{function}({sub + 1},{remaining})', '42501')
        scoped_denied[function] = '42501'
    return dict(global_denied=denied, stale_generation_denied=True, wrong_subscription_denied=scoped_denied, bounded_bootstrap_denied=True)


def verify_activation(control, slot, namespace, sources, mirrors):
    registration, = map(json.loads, control.query(f'''SELECT to_jsonb(n) FROM (
        SELECT subscription_id,generation,snapshot_mode,slot_name
        FROM {SCHEMA}.native_registration WHERE slot_name='{slot}'
    ) n'''))
    sub = registration['subscription_id']
    generation = registration['generation']
    scope = f'lake_direct_{sub}'
    assert registration['snapshot_mode'] == 'resumable', registration
    try:
        wait_until(control, f'''SELECT EXISTS (SELECT FROM {KEEPERS}
            WHERE subscription_id={sub} AND activated AND released_at IS NOT NULL
                AND dispatch_verified_at >= released_at)''', timeout=120)
    except AssertionError as failure:
        status = control.query(f'''SELECT to_jsonb(s) FROM {SCHEMA}.native_subscription_status s
            WHERE subscription_id={sub}''')
        raise AssertionError(f'resumable activation did not reach capture admission: {status}') from failure
    registration['slot_state'], registration['control_schema'], registration['target_schema'] = control.query(f'''
        SELECT slot_state,control_namespace::regnamespace,target_namespace::regnamespace
        FROM {SCHEMA}.native_registration WHERE subscription_id={sub}''')[0].split('|')
    assert (registration['slot_state'], registration['control_schema'], registration['target_schema']) == (
        'ready', scope, namespace), registration
    wait_until(control, f'''SELECT slot_active AND slot_health='ready' AND service_state='running'
        FROM {SCHEMA}.native_subscription_status WHERE subscription_id={sub}''', timeout=90)
    assert control.query(f'''SELECT active AND NOT temporary AND plugin='pgoutput' AND database=current_database()
        FROM pg_replication_slots WHERE slot_name='{slot}' ''') == ['t']

    keeper, = map(json.loads, control.query(f'''SELECT to_jsonb(k) FROM (
        SELECT attempt_id,generation,slot_name,snapshot_name,consistent_lsn,copier_epoch,activated,
            released_at,dispatch_verified_at,invalidation_reason
        FROM {KEEPERS} WHERE subscription_id={sub}
    ) k'''))
    assert keeper['generation'] == generation and keeper['slot_name'] == slot and keeper['copier_epoch'] > 0, keeper
    assert keeper['activated'] and keeper['invalidation_reason'] is None, keeper
    attempt = keeper['attempt_id']
    boundary = keeper['consistent_lsn']
    source_oids = [int(control.query(f"SELECT '{source}'::regclass::oid")[0]) for source in sources]
    target_oids = [int(control.query(f"SELECT '{mirror}'::regclass::oid")[0]) for mirror in mirrors]
    all_receipts = list(map(json.loads, control.query(f'''SELECT to_jsonb(a) FROM (
        SELECT attempt_id,subscription_id,generation,slot_name,source_relation::bigint AS source_oid,
            target_relation::bigint AS target_oid,published_lsn,replay_lsn,copied_rows,copied_bytes
        FROM {ACTIVATIONS} WHERE subscription_id={sub}
    ) a''')))
    assert len(all_receipts) == len(TABLES), all_receipts
    by_source = {receipt['source_oid']: receipt for receipt in all_receipts}
    receipts = [by_source[oid] for oid in source_oids]
    for target_oid, copied, receipt in zip(target_oids, ROW_COUNTS, receipts, strict=True):
        assert (receipt['attempt_id'], receipt['subscription_id'], receipt['generation'], receipt['slot_name'],
                receipt['target_oid'], receipt['published_lsn'], receipt['replay_lsn'], receipt['copied_rows']) == (
                    attempt, sub, generation, slot, target_oid, boundary, boundary, copied), receipt
        assert receipt['copied_bytes'] > 0, receipt

    snapshot, = map(json.loads, control.query(f'SELECT to_jsonb(s) FROM {scope}.snapshot_state s'))
    assert (snapshot['snapshot_name'], snapshot['consistent_lsn'], snapshot['table_count'],
            snapshot['rows_copied'], snapshot['input_bytes']) == (
                keeper['snapshot_name'], boundary, len(TABLES), sum(ROW_COUNTS),
                sum(receipt['copied_bytes'] for receipt in receipts)), snapshot
    assert control.query(f'''SELECT published_lsn='{boundary}'::pg_lsn AND replay_floor=published_lsn
        AND commits=0 AND publications=0 FROM {SCHEMA}.native_receipt({sub})''') == ['t']
    stages_removed = ' AND '.join(
        f"to_regclass('{SCHEMA}.native_snapshot_stage_{attempt}_{oid}') IS NULL" for oid in source_oids
    )
    assert control.query(f'''SELECT {stages_removed}
        AND NOT EXISTS (SELECT FROM {SCHEMA}.native_snapshot_reservations WHERE subscription_id={sub})
        AND NOT EXISTS (SELECT FROM {SCHEMA}.native_snapshot_copy_progress WHERE attempt_id={attempt})
        AND NOT EXISTS (SELECT FROM {SCHEMA}.native_snapshot_chunk_receipts WHERE attempt_id={attempt})
        AND NOT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name=concat('lake_direct_copy_',
            (SELECT oid FROM pg_database WHERE datname=current_database()),'_', {attempt}))''') == ['t']
    return dict(registration=registration, keeper=keeper, snapshot=snapshot, activation_receipts=receipts,
                keeper_cleanup_verified=True)


def cleanup(control, schema, namespace, worker, slot, publication):
    rows = control.query(f'''SELECT subscription_id FROM {SCHEMA}.subscriptions WHERE subscription_name='{slot}' ''')
    if rows:
        sub = int(rows[0])
        wait_until(control, f'''SELECT NOT EXISTS (SELECT FROM {KEEPERS}
            WHERE subscription_id={sub} AND released_at IS NULL)''', timeout=60)
        control.query(f'ALTER SUBSCRIPTION {slot} DISABLE')
        wait_until(control, f'''SELECT NOT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name='{slot}' AND active)
            AND NOT EXISTS (SELECT FROM pg_stat_activity WHERE usename='{worker}' AND datname=current_database())''',
                   timeout=30)
        control.query(f'DROP SUBSCRIPTION {slot}')
        assert control.query(f'''SELECT to_regnamespace('lake_direct_{sub}') IS NULL
            AND NOT EXISTS (SELECT FROM {SCHEMA}.native_registration WHERE subscription_id={sub})
            AND NOT EXISTS (SELECT FROM {SCHEMA}.native_target_identity WHERE subscription_id={sub})
            AND NOT EXISTS (SELECT FROM {KEEPERS} WHERE subscription_id={sub})
            AND NOT EXISTS (SELECT FROM {ACTIVATIONS} WHERE subscription_id={sub})''') == ['t']
    control.query(f'''DROP PUBLICATION IF EXISTS {publication};
        DROP SCHEMA IF EXISTS {namespace} CASCADE;
        DROP SCHEMA IF EXISTS {schema} CASCADE''')
    if control.query(f"SELECT EXISTS (SELECT FROM pg_roles WHERE rolname='{worker}')") == ['t']:
        control.query(f'DROP OWNED BY {worker}; DROP ROLE {worker}')
    assert control.query(f'''SELECT NOT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name='{slot}')
        AND NOT EXISTS (SELECT FROM pg_roles WHERE rolname='{worker}')
        AND NOT EXISTS (SELECT FROM pg_publication WHERE pubname='{publication}')
        AND to_regnamespace('{namespace}') IS NULL AND to_regnamespace('{schema}') IS NULL''') == ['t']


def exercise(conninfo, delegated=False):
    if not __debug__:
        raise RuntimeError('snapshot verification requires Python assertions')
    psql_args = ['psql', '-XAtqw', '-v', 'ON_ERROR_STOP=1', '-v', 'VERBOSITY=verbose', '--dbname']
    psql = psql_args + [conninfo + ' replication=false connect_timeout=10']
    schema = 'native_optin_' + uuid.uuid4().hex[:12]
    namespace = schema + '_mirror'
    publication, slot, worker = (schema + '_' + suffix for suffix in ('pub', 'retained', 'worker'))
    sources = tuple(f'{schema}.{name}' for name in TABLES)
    mirrors = tuple(f'{namespace}.{name}' for name in TABLES)
    published_sources = ','.join(sources)
    with ExitStack() as fixture:
        credentials = fixture.enter_context(tempfile.NamedTemporaryFile(mode='w', dir='/tmp'))
        print(f'LAKE_DESTINATION_USER={worker}', 'LAKE_DESTINATION_TLS_MODE=disable',
              sep='\n', file=credentials, flush=True)
        control = Session(psql)
        fixture.callback(control.close)
        if control.query(f'SELECT EXISTS (SELECT FROM {SCHEMA}.subscriptions)') != ['f']:
            raise RuntimeError('the opt-in snapshot fixture requires an empty disposable database')
        database, port, login = control.query('SELECT current_database(); SHOW port; SELECT current_user')
        loopback = f'host=127.0.0.1 port={int(port)} dbname={escaped_conninfo(database)} sslmode=disable'
        local = f'{loopback} user={escaped_conninfo(login)}'

        operator = control
        if delegated:
            admin, source_login, secret = fixture.enter_context(delegated_login(control, schema))
            operator_psql = psql_args + [f'{loopback} user={admin} replication=false connect_timeout=10']
            operator = Session(operator_psql)
            fixture.callback(operator.close)
            assert operator.query('''SELECT session_user=current_user AND NOT rolsuper AND NOT rolreplication
                AND NOT rolcreaterole AND NOT rolcreatedb AND NOT rolbypassrls
                AND NOT pg_has_role(session_user,'lake_replication_admin','MEMBER')
                AND NOT has_table_privilege('lake_replication.source_connections','SELECT')
                AND NOT has_table_privilege('lake_replication.source_connections','INSERT')
                AND NOT has_table_privilege(
                'lake_replication.native_registration','UPDATE') AND NOT has_table_privilege(
                'lake_replication.worker_launch_config','INSERT') AND NOT has_table_privilege(
                'lake_replication.native_delegations','INSERT')
                FROM pg_roles WHERE rolname=session_user''') == ['t']
            refuse(operator, 'lake_replication.manage_delegated_native(1)', '42501')
            refuse(operator, "lake_replication.store_delegated_native_source(1,'x','x','x')", '42501')
            local = f'{loopback} user={source_login} password={secret}'

        def create(options, target=namespace):
            return f'''CREATE SUBSCRIPTION {slot} CONNECTION {sql_literal(local)} PUBLICATION {publication}
                WITH (lake_target='iceberg',lake_native_worker='{worker}', lake_target_schema='{target}',
                    lake_credential_file={sql_literal(credentials.name)},{options})'''

        seed_heaps = '\n'.join(f'''CREATE TABLE {table} (id bigint PRIMARY KEY,note text);
            INSERT INTO {table}
            SELECT id, CASE WHEN id % 19=0 THEN NULL ELSE 'café ' || id::text END
            FROM generate_series(1,{count}) AS seed(id);''' for table, count in zip(sources, ROW_COUNTS, strict=True))
        try:
            control.query(f'''CREATE ROLE {worker} LOGIN;
                CREATE SCHEMA {schema}; CREATE SCHEMA {namespace};
                {seed_heaps}
                CREATE PUBLICATION {publication} FOR TABLE {published_sources};
                GRANT USAGE ON SCHEMA {schema} TO {worker};
                GRANT SELECT ON {published_sources} TO {worker}''')
            if delegated:
                control.query(f'''GRANT USAGE ON SCHEMA {schema} TO {source_login};
                    GRANT SELECT ON {published_sources} TO {source_login}''')
                reject_statement(operator_psql, create("lake_snapshot_mode='resumable'"),
                              '42501', 'no matching provider delegation')
                control.query(f'''INSERT INTO lake_replication.native_delegations
                    VALUES ('{admin}'::regrole,'{worker}'::regrole,'{source_login}'::regrole,
                            (SELECT oid FROM pg_publication WHERE pubname='{publication}'),
                            '{namespace}'::regnamespace,{sql_literal(credentials.name)})''')
                reject_statement(operator_psql, create("lake_snapshot_mode='resumable'").replace(
                    credentials.name, credentials.name + '.other'), '42501', 'no matching provider delegation')
            rejected_options = invalid_options(psql, create, namespace)
            rejected_options['unsupported_schema'] = reject_statement(
                psql, f'BEGIN; ALTER TABLE {sources[0]} ADD COLUMN unsupported date; ' +
                create("lake_snapshot_mode='resumable'"), '22023', 'outside the resumable snapshot subset')
            bounded = create("lake_snapshot_mode='bounded'")
            assert control.query(f"""BEGIN; {bounded};
                SELECT snapshot_mode FROM {SCHEMA}.native_registration WHERE slot_name='{slot}';
                ROLLBACK""") == ['bounded']
            assert control.query(f'''SELECT NOT EXISTS (SELECT FROM {SCHEMA}.subscriptions WHERE subscription_name='{slot}')
                AND NOT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name='{slot}')''') == ['t']
            operator.query(create("lake_snapshot_mode='resumable'"))

            result = verify_activation(control, slot, namespace, sources, mirrors)
            registration = result['registration']
            sub, generation, scope = (registration[key] for key in ('subscription_id', 'generation', 'control_schema'))
            keeper = result['keeper']
            first_source = result['activation_receipts'][0]['source_oid']
            worker_session = Session(psql_args + [f'{loopback} user={worker} replication=false connect_timeout=10'])
            try:
                result['worker_grants'] = verify_worker_grants(worker_session, worker, scope, sub, generation,
                                                              keeper['attempt_id'], first_source)
            finally:
                worker_session.close()
            initial_counts = compare_current_rows(control, sources, mirrors, ROW_COUNTS)
            control.query(f'''BEGIN;
                UPDATE {sources[0]} SET note='updated after activation' WHERE id=1;
                DELETE FROM {sources[0]} WHERE id={ROW_COUNTS[0]};
                INSERT INTO {sources[1]} VALUES ({ROW_COUNTS[1] + 1},'inserted after activation');
                COMMIT''')
            cdc = wait_for_cdc(control, slot, 1, keeper['consistent_lsn'])
            assert cdc['generation'] == generation and cdc['publications'] == 1, cdc
            final_counts = compare_current_rows(control, sources, mirrors, (ROW_COUNTS[0] - 1, ROW_COUNTS[1] + 1))
            assert [int(control.query(f"SELECT '{mirror}'::regclass::oid")[0]) for mirror in mirrors] == [
                receipt['target_oid'] for receipt in result['activation_receipts']]
            if delegated:
                # Provider revocation must take effect before the next lifecycle command.
                control.query(f'''UPDATE lake_replication.native_delegations
                    SET credential_file=credential_file||'.other' WHERE operator_oid='{admin}'::regrole''')
                reject_statement(operator_psql, f'ALTER SUBSCRIPTION {slot} DISABLE',
                              '42501', 'no matching provider delegation')
                control.query(f'''UPDATE lake_replication.native_delegations
                    SET credential_file={sql_literal(credentials.name)} WHERE operator_oid='{admin}'::regrole''')
                reject_statement(operator_psql, f'BEGIN; DROP SUBSCRIPTION {slot}',
                              '25001', 'transaction block')
            operator.query(f'ALTER SUBSCRIPTION {slot} DISABLE')
            wait_until(control, f'''SELECT NOT active FROM pg_replication_slots
                WHERE slot_name='{slot}' ''', timeout=30)
            control.query(f'''BEGIN;
                UPDATE {sources[0]} SET note='while stopped' WHERE id=2;
                DELETE FROM {sources[1]} WHERE id=1;
                COMMIT''')
            operator.query(f'ALTER SUBSCRIPTION {slot} ENABLE')
            resumed = wait_for_cdc(control, slot, 2, cdc['published_lsn'])
            assert resumed['generation'] > generation and resumed['publications'] == 2, resumed
            resumed_counts = compare_current_rows(control, sources, mirrors, (ROW_COUNTS[0] - 1, ROW_COUNTS[1]))
            assert control.query(f'''SELECT snapshot_mode='resumable' AND
                (SELECT count(*)=1 AND min(attempt_id)={keeper['attempt_id']}
                 FROM {KEEPERS} WHERE subscription_id={sub})
                FROM {SCHEMA}.native_subscription_status WHERE subscription_id={sub}''') == ['t']
            assert [int(control.query(f"SELECT '{mirror}'::regclass::oid")[0]) for mirror in mirrors] == [
                receipt['target_oid'] for receipt in result['activation_receipts']]
            result.update(invalid_options=rejected_options, cdc=cdc, page_size=PAGE_SIZE,
                          resumed=resumed, resumed_counts=resumed_counts, bounded_rollback_verified=True,
                          tables={table: dict(initial_rows=initial, final_rows=final, rows_exact=True)
                                  for table, initial, final in zip(TABLES, initial_counts, final_counts, strict=True)})
            if delegated:
                operator.query(f'ALTER SUBSCRIPTION {slot} DISABLE')
                wait_until(control, f"SELECT NOT active FROM pg_replication_slots WHERE slot_name='{slot}'", timeout=30)
                operator.query(f'DROP SUBSCRIPTION {slot}')
                assert control.query(f'''SELECT to_regnamespace('{scope}') IS NULL
                    AND NOT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name='{slot}')
                    AND NOT EXISTS (SELECT FROM {SCHEMA}.subscriptions WHERE subscription_id={sub})''') == ['t']
                result['delegated'] = dict(superuser=False, replication=False, direct_writes=False,
                                           missing_binding_denied=True, direct_call_denied=True, dropped=True,
                                           transaction_drop_denied=True, changed_binding_denied=True,
                                           credential_table_access=False, broad_admin=False)
        finally:
            cleanup_control = Session(psql)
            fixture.callback(cleanup_control.close)
            cleanup_control.query("SET statement_timeout='25s'; SET lock_timeout='5s'")
            if delegated:
                cleanup_control.query(f"DELETE FROM lake_replication.native_delegations WHERE operator_oid='{admin}'::regrole")
            cleanup(cleanup_control, schema, namespace, worker, slot, publication)
        result['cleanup_verified'] = True
        return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('conninfo', help='superuser keyword/value libpq connection to a disposable installed primary')
    parser.add_argument('--delegated', action='store_true',
                        help='disposable container only, temporarily require SCRAM for a new loopback source role')
    args = parser.parse_args()
    if args.conninfo.startswith(('postgresql://', 'postgres://')) or '=' not in args.conninfo:
        parser.error('use keyword/value conninfo and keep passwords out of the command line')
    print(json.dumps(exercise(args.conninfo, args.delegated)))
