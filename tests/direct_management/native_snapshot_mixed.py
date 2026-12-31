#!/usr/bin/env python3
"""Verify private managed keeper activation for empty, small and large heaps."""
import argparse
from contextlib import ExitStack
import json
import tempfile
import uuid

from native_snapshot_installed_activation import (
    Session,
    blocked_activation,
    blocked_copier,
    escaped_conninfo,
    install_copier_pause,
    install_keeper_selector,
    install_test_calls,
    sql_literal,
    wait_for_cdc,
    wait_until,
)


TABLES = ('empty_rows', 'small_rows', 'large_rows')
KEY_TYPES = ('bigint', 'smallint', 'bigint')
PAGE_SIZE = 1024
PAUSE_CHUNK = 32
LARGE_ROWS = 131_073
SMALL_VALUES = """VALUES ('-32768'::smallint,'café'::text),
    (0::smallint,NULL),(32767::smallint,'')"""
SEEDS = (
    'SELECT NULL::bigint AS id, NULL::text AS note WHERE false',
    SMALL_VALUES,
    f"""SELECT id, CASE WHEN id % 17 = 0 THEN NULL ELSE rpad(id::text,128,'x') END AS note
        FROM generate_series(1::bigint,{LARGE_ROWS}::bigint) AS seed(id)""",
)

KEEPERS = 'lake_replication.native_snapshot_keepers'
PROGRESS = 'lake_replication.native_snapshot_copy_progress'
CHUNKS = 'lake_replication.native_snapshot_chunk_receipts'
ACTIVATIONS = 'lake_replication.native_snapshot_activations'
RESERVATIONS = 'lake_replication.native_snapshot_reservations'


def exact_rows(expected, mirror):
    # Compare both directions with multiplicity and bytewise text equality.
    return f"""(WITH expected AS MATERIALIZED (
        SELECT id,note COLLATE "C" FROM ({expected}) AS seed(id,note)
    ), actual AS MATERIALIZED (SELECT id,note COLLATE "C" FROM {mirror})
    SELECT NOT EXISTS (
        (TABLE expected EXCEPT ALL TABLE actual)
        UNION ALL
        (TABLE actual EXCEPT ALL TABLE expected)))"""


def observe_activation(control, schema, sub, source_oids, mirrors):
    observation = f'{schema}.activation_observation'
    comparisons = '\n'.join(
        f'WHEN {oid} THEN {exact_rows(seed, mirror)}'
        for oid, seed, mirror in zip(source_oids, SEEDS, mirrors)
    )
    control.query(f'''CREATE TABLE {observation} (
        source_relation oid PRIMARY KEY, rows_exact boolean NOT NULL,
        staged_rows bigint NOT NULL, verified_rows bigint NOT NULL,
        staged_bytes bigint NOT NULL, verified_bytes bigint NOT NULL,
        pages bigint NOT NULL, verified_pages bigint NOT NULL,
        terminal_rows integer NOT NULL, verified boolean NOT NULL,
        managed_receipt jsonb NOT NULL
    );
    CREATE FUNCTION {schema}.observe_mixed_activation() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    BEGIN
        IF NEW.source_relation={source_oids[-1]} THEN
            PERFORM pg_advisory_xact_lock(1818321767,{sub});
        END IF;
        INSERT INTO {observation}
        SELECT NEW.source_relation, CASE NEW.source_relation {comparisons} END,
            p.staged_rows,p.verified_rows,p.staged_bytes,p.verified_bytes,
            p.next_chunk,p.verified_next_chunk,c.row_count,p.verified,
            (SELECT to_jsonb(r) FROM lake_replication.native_receipt({sub}) r)
        FROM {PROGRESS} p JOIN {CHUNKS} c USING (attempt_id,source_relation)
        WHERE (p.attempt_id,p.source_relation)=(NEW.attempt_id,NEW.source_relation)
            AND c.chunk=p.next_chunk-1 AND c.terminal;
        RETURN NEW;
    END $$;
    REVOKE ALL ON FUNCTION {schema}.observe_mixed_activation() FROM PUBLIC;
    CREATE CONSTRAINT TRIGGER observe_mixed_activation AFTER INSERT ON {ACTIVATIONS}
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.subscription_id={sub})
    EXECUTE FUNCTION {schema}.observe_mixed_activation()''')
    return observation


def compare_current_rows(control, sources, mirrors, expected_counts):
    counts = []
    for source, mirror, count in zip(sources, mirrors, expected_counts):
        exact, actual = control.query(
            f'SELECT {exact_rows(f"SELECT id,note FROM {source}", mirror)},'
            f'(SELECT count(*) FROM {mirror})', timeout=90
        )[0].split('|')
        assert (exact, int(actual)) == ('t', count), (source, exact, actual)
        counts.append(int(actual))
    return counts


def verify_keeper(control, dispatch, schema, worker, slot, sub, generation, sources, mirrors):
    scope = f'lake_direct_{sub}'
    source_oids = [int(control.query(f"SELECT '{table}'::regclass::oid")[0]) for table in sources]
    assert source_oids == sorted(source_oids)
    install_test_calls(control, scope, worker, multi=True)
    install_keeper_selector(control, scope, worker, PAGE_SIZE)
    install_copier_pause(control, schema, sub, PAUSE_CHUNK, source_oid=source_oids[-1])
    observation = observe_activation(control, schema, sub, source_oids, mirrors)

    control.query(f"SELECT pg_stat_reset_replication_slot('{slot}')")
    feedback = f'''SELECT jsonb_build_object('active',s.active,'restart_lsn',s.restart_lsn,
        'confirmed_flush_lsn',s.confirmed_flush_lsn,'stats_reset',r.stats_reset)
        FROM pg_replication_slots s JOIN pg_stat_replication_slots r USING (slot_name)
        WHERE slot_name='{slot}' '''
    before, = map(json.loads, control.query(feedback))
    assert not before['active'] and before['confirmed_flush_lsn'] and before['stats_reset']

    invisible = 'SELECT ' + ' AND '.join(
        [f"to_regclass('{mirror}') IS NULL" for mirror in mirrors]
        + [f'NOT EXISTS (SELECT FROM {scope}.{relation})'
           for relation in ('stream', 'mapping', 'snapshot_state', 'snapshot_tables')]
        + [f'NOT EXISTS (SELECT FROM {ACTIVATIONS} WHERE subscription_id={sub})',
           f'NOT EXISTS (SELECT FROM lake_replication.native_target_identity WHERE subscription_id={sub})',
           f'NOT EXISTS (SELECT FROM {observation})']
    )
    control.query(f'SELECT pg_advisory_lock(1818321766,{sub}); SELECT pg_advisory_lock(1818321767,{sub})')
    dispatch.query('COMMIT')
    blocked = blocked_copier(worker, slot, sub, generation)
    wait_until(control, f'SELECT EXISTS ({blocked})', timeout=120)
    attempt_text, copier_pid, boundary, snapshot_name = control.query(blocked)[0].split('|')
    attempt = int(attempt_text)
    assert control.query(f'''SELECT source_relation,staged_rows,next_chunk,complete
        FROM {PROGRESS} WHERE attempt_id={attempt} ORDER BY source_relation''') == [
        f'{source_oids[0]}|0|1|t',
        f'{source_oids[1]}|3|1|t',
        f'{source_oids[2]}|{PAUSE_CHUNK * PAGE_SIZE}|{PAUSE_CHUNK}|f',
    ]
    reservation, = map(json.loads, control.query(f'''SELECT to_jsonb(r) FROM {RESERVATIONS} r
        JOIN pg_replication_slots s ON s.slot_name=r.exporter_slot AND s.active_pid=r.exporter_pid
        WHERE r.attempt_id={attempt} AND s.temporary AND s.active'''))
    assert list(map(int, reservation['source_tables'])) == source_oids
    assert control.query(invisible) == ['t']
    assert json.loads(control.query(feedback)[0]) == before

    empty, small, large = sources
    affected = control.query(f'''BEGIN;
        INSERT INTO {empty} VALUES (1,NULL) RETURNING id;
        UPDATE {small} SET note='retained café' WHERE id='-32768'::smallint RETURNING id;
        DELETE FROM {small} WHERE id=0 RETURNING id;
        INSERT INTO {small} VALUES (1,'retained small insert') RETURNING id;
        UPDATE {large} SET note='retained staged update' WHERE id=1 RETURNING id;
        UPDATE {large} SET note=NULL WHERE id={LARGE_ROWS - 1} RETURNING id;
        DELETE FROM {large} WHERE id={LARGE_ROWS} RETURNING id;
        INSERT INTO {large} VALUES ({LARGE_ROWS + 1},'retained large insert') RETURNING id;
        COMMIT''')
    assert affected == list(map(str, (1, -32768, 0, 1, 1, LARGE_ROWS - 1,
                                      LARGE_ROWS, LARGE_ROWS + 1)))
    assert control.query(f'SELECT pg_advisory_unlock(1818321766,{sub})') == ['t']

    pending_activation = f'{blocked_activation(worker, slot, sub, generation)} AND k.attempt_id={attempt}'
    wait_until(control, f'SELECT EXISTS ({pending_activation})', timeout=240)
    _, _, pending_boundary, pending_snapshot = control.query(pending_activation)[0].split('|')
    assert (pending_boundary, pending_snapshot) == (boundary, snapshot_name)
    assert control.query(invisible) == ['t']
    pending, = map(json.loads, control.query(feedback))
    assert pending == before
    assert control.query(f'SELECT pg_advisory_unlock(1818321767,{sub})') == ['t']

    wait_until(control, f'''SELECT activated AND released_at IS NOT NULL AND dispatch_verified_at>=released_at
        FROM {KEEPERS} WHERE attempt_id={attempt}''', timeout=120)
    assert control.query(f'''SELECT copier_epoch,copier_pid,consistent_lsn,snapshot_name
        FROM {KEEPERS} WHERE subscription_id={sub}''') == [f'1|{copier_pid}|{boundary}|{snapshot_name}']
    snapshot, = map(json.loads, control.query(f'SELECT to_jsonb(s) FROM {scope}.snapshot_state s'))
    target_oids = [int(control.query(f"SELECT '{table}'::regclass::oid")[0]) for table in mirrors]
    assert len(set(target_oids)) == len(TABLES)
    receipts = list(map(json.loads, control.query(f'''SELECT to_jsonb(a) FROM {ACTIVATIONS} a
        WHERE subscription_id={sub} ORDER BY source_relation''')))
    observations = list(map(json.loads, control.query(f'''SELECT to_jsonb(o) FROM {observation} o
        ORDER BY source_relation''')))
    assert len(receipts) == len(observations) == len(TABLES)
    tables = {}
    managed_receipt = dict(published_lsn=boundary, replay_floor=boundary, commits=0, publications=0)
    activation_counts = (0, 3, LARGE_ROWS)
    expected_pages = (1, 1, (LARGE_ROWS + PAGE_SIZE - 1) // PAGE_SIZE)
    terminal_counts = (0, 3, LARGE_ROWS % PAGE_SIZE)
    for name, key_type, source, target, receipt, observed, rows, pages, terminal in zip(
            TABLES, KEY_TYPES, source_oids, target_oids, receipts, observations,
            activation_counts, expected_pages, terminal_counts):
        assert [receipt['attempt_id'], receipt['subscription_id'], receipt['generation'],
                receipt['slot_name'], int(receipt['source_relation']), int(receipt['target_relation'])] == [
            attempt, sub, generation, slot, source, target]
        assert receipt['published_lsn'] == receipt['replay_lsn'] == boundary
        assert int(observed['source_relation']) == source
        assert observed['rows_exact'] and observed['verified'] and observed['managed_receipt'] == managed_receipt
        assert observed['staged_rows'] == observed['verified_rows'] == receipt['copied_rows'] == rows
        assert observed['staged_bytes'] == observed['verified_bytes'] == receipt['copied_bytes']
        assert observed['pages'] == observed['verified_pages'] == pages and observed['terminal_rows'] == terminal
        assert control.query(f'''SELECT format_type(atttypid,atttypmod) FROM pg_attribute
            WHERE attrelid={target} AND attname='id' AND NOT attisdropped''') == [key_type]
        tables[name] = dict(key_type=key_type, activation_receipt=receipt, activation_rows_exact=observed['rows_exact'],
                            staged_pages=pages, verified_pages=pages, terminal_rows=terminal)
    assert receipts[0]['copied_bytes'] == 2
    assert [snapshot[key] for key in ('table_count', 'snapshot_name', 'consistent_lsn',
                                      'rows_copied', 'input_bytes')] == [
        len(TABLES), snapshot_name, boundary, sum(activation_counts), sum(r['copied_bytes'] for r in receipts)]
    assert control.query(f'''SELECT source_relation,rows_copied,input_bytes FROM {scope}.snapshot_tables
        ORDER BY source_relation''') == [
        f'{r["source_relation"]}|{r["copied_rows"]}|{r["copied_bytes"]}' for r in receipts
    ]

    stages_removed = ' AND '.join(
        f"to_regclass('lake_replication.native_snapshot_stage_{attempt}_{oid}') IS NULL"
        for oid in source_oids
    )
    assert control.query(f'''SELECT {stages_removed}
        AND NOT EXISTS (SELECT FROM {RESERVATIONS} WHERE subscription_id={sub})
        AND NOT EXISTS (SELECT FROM {PROGRESS} WHERE attempt_id={attempt})
        AND NOT EXISTS (SELECT FROM {CHUNKS} WHERE attempt_id={attempt})
        AND NOT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name='{reservation['exporter_slot']}')
        AND NOT EXISTS (SELECT FROM pg_stat_activity WHERE (pid,backend_start) IN (
            ({reservation['guard_pid']},{sql_literal(reservation['guard_started_at'])}::timestamptz),
            ({reservation['exporter_pid']},{sql_literal(reservation['exporter_started_at'])}::timestamptz)))''') == ['t']

    replay = wait_for_cdc(control, slot, 1, boundary)
    assert replay['generation'] == generation and replay['publications'] == 1
    retained_counts = compare_current_rows(control, sources, mirrors, (1, 3, LARGE_ROWS))
    control.query(f'''BEGIN;
        INSERT INTO {empty} VALUES (2,'new empty-heap row');
        INSERT INTO {small} VALUES (2,'new small-heap row');
        INSERT INTO {large} VALUES ({LARGE_ROWS + 2},'new large-heap row');
        COMMIT''')
    continued = wait_for_cdc(control, slot, 2, replay['published_lsn'])
    assert continued['generation'] == generation and continued['publications'] == 2
    final_counts = compare_current_rows(control, sources, mirrors, (2, 4, LARGE_ROWS + 1))
    assert target_oids == [int(control.query(f"SELECT '{table}'::regclass::oid")[0]) for table in mirrors]
    final_slot, = map(json.loads, control.query(feedback))
    assert final_slot['active'] and final_slot['stats_reset'] == before['stats_reset']
    for name, retained, final in zip(TABLES, retained_counts, final_counts):
        tables[name].update(retained_rows=retained, final_rows=final, retained_rows_exact=True, final_rows_exact=True)
    return dict(subscription_id=sub, generation=generation, slot_name=slot, attempt_id=attempt,
                page_size=PAGE_SIZE, committed_large_pages_at_pause=PAUSE_CHUNK, boundary=boundary,
                snapshot_name=snapshot_name, snapshot_state=snapshot, tables=tables,
                retained_slot_before=before, retained_slot_pending=pending, retained_slot_final=final_slot,
                replay=replay, continued=continued, keeper_cleanup_verified=True)


def cleanup(control, schema, namespace, worker, slot, publication):
    sub = control.query(f'''SELECT subscription_id FROM lake_replication.native_registration
        WHERE slot_name='{slot}' ''')
    if sub:
        sub_id = int(sub[0])
        control.query(f'ALTER SUBSCRIPTION {slot} DISABLE')
        wait_until(control, f'''SELECT NOT EXISTS (SELECT FROM pg_stat_activity
            WHERE usename='{worker}' AND datname=current_database())
            AND NOT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name='{slot}' AND active)''', timeout=30)
        control.query(f'''SELECT lake_replication.reconcile_native_snapshot_keeper({sub_id},attempt_id)
            FROM {KEEPERS} WHERE subscription_id={sub_id} AND released_at IS NULL''')
        control.query(f'DROP SUBSCRIPTION {slot}')
        assert control.query(f"SELECT to_regnamespace('lake_direct_{sub_id}') IS NULL") == ['t']
    cleanup_objects(control, schema, namespace, worker, slot, publication)


def cleanup_objects(control, schema, namespace, worker, slot, publication):
    # Also reclaim a slot created before the manual ready-state update if setup failed.
    control.query(f"""SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
        WHERE slot_name='{slot}' AND database=current_database() AND plugin='pgoutput' AND NOT temporary;
        DROP PUBLICATION IF EXISTS {publication};
        DROP SCHEMA IF EXISTS {namespace} CASCADE;
        DROP SCHEMA IF EXISTS {schema} CASCADE""")
    if control.query(f"SELECT EXISTS (SELECT FROM pg_roles WHERE rolname='{worker}')") == ['t']:
        control.query(f'DROP OWNED BY {worker}; DROP ROLE {worker}')
    assert control.query(f'''SELECT NOT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name='{slot}')
        AND NOT EXISTS (SELECT FROM pg_roles WHERE rolname='{worker}')
        AND NOT EXISTS (SELECT FROM pg_publication WHERE pubname='{publication}')
        AND to_regnamespace('{namespace}') IS NULL AND to_regnamespace('{schema}') IS NULL''') == ['t']


def exercise(conninfo, tables=TABLES, seeds=SEEDS, key_types=KEY_TYPES, verify=verify_keeper):
    if not __debug__:
        raise RuntimeError('snapshot verification requires Python assertions')
    psql = ['psql', '-XAtqw', '-v', 'ON_ERROR_STOP=1', '-v', 'VERBOSITY=verbose',
            '--dbname', conninfo + ' replication=false connect_timeout=10']
    schema = 'native_mixed_' + uuid.uuid4().hex[:12]
    namespace = schema + '_mirror'
    publication, slot, worker = (schema + '_' + suffix for suffix in ('pub', 'retained', 'worker'))
    sources = tuple(f'{schema}.{name}' for name in tables)
    mirrors = tuple(f'{namespace}.{name}' for name in tables)
    published_sources = ','.join(sources)

    with ExitStack() as fixture:
        cleanup_control = Session(psql)
        fixture.callback(cleanup_control.close)
        if cleanup_control.query('SELECT EXISTS (SELECT FROM lake_replication.subscriptions)') != ['f']:
            raise RuntimeError('the mixed snapshot fixture requires an empty disposable database')
        credentials = fixture.enter_context(tempfile.NamedTemporaryFile(mode='w', dir='/tmp'))
        print(f'LAKE_DESTINATION_USER={worker}', 'LAKE_DESTINATION_TLS_MODE=disable',
              sep=chr(10), file=credentials, flush=True)
        try:
            with ExitStack() as connections:
                control = Session(psql)
                connections.callback(control.close)
                dispatch = Session(psql)
                connections.callback(dispatch.close)
                database, port, login = control.query('SELECT current_database(); SHOW port; SELECT current_user')
                local = (f'host=127.0.0.1 port={int(port)} dbname={escaped_conninfo(database)} '
                         f'user={escaped_conninfo(login)} sslmode=disable')
                seed_heaps = '\n'.join(f'CREATE TABLE {table} (id {key_type} PRIMARY KEY,note text);'
                                       f'INSERT INTO {table} {seed};' for table, seed, key_type in
                                       zip(sources, seeds, key_types, strict=True))
                control.query(f'''CREATE ROLE {worker} LOGIN;
                    CREATE SCHEMA {schema};
                    CREATE SCHEMA {namespace};
                    {seed_heaps}
                    CREATE PUBLICATION {publication} FOR TABLE {published_sources};
                    GRANT USAGE ON SCHEMA {schema} TO {worker};
                    GRANT SELECT ON {published_sources} TO {worker};
                    BEGIN;
                    CREATE SUBSCRIPTION {slot} CONNECTION {sql_literal(local)}
                    PUBLICATION {publication} WITH (lake_target='iceberg',lake_publication_mode='native',
                        lake_native_worker='{worker}',lake_target_schema='{namespace}',
                        lake_credential_file={sql_literal(credentials.name)});
                    ALTER SUBSCRIPTION {slot} DISABLE;
                    COMMIT''', timeout=90)
                sub, = map(int, control.query(f'''SELECT subscription_id FROM lake_replication.native_registration
                    WHERE slot_name='{slot}' AND NOT running'''))
                control.query(f"SELECT pg_create_logical_replication_slot('{slot}','pgoutput')")
                # Hold launcher dispatch until the private keeper calls and pause triggers are installed.
                dispatch.query("BEGIN; SET LOCAL lock_timeout='5s'; LOCK TABLE lake_replication.subscriptions IN SHARE MODE")
                control.query(f'''UPDATE lake_replication.native_registration SET slot_state='ready' WHERE subscription_id={sub};
                    SELECT lake_replication.install_native_control({sub});
                    UPDATE lake_replication.native_registration SET control_namespace='lake_direct_{sub}'::regnamespace
                    WHERE subscription_id={sub};
                    UPDATE lake_replication.service_status SET desired_state='running' WHERE subscription_id={sub};
                    UPDATE lake_replication.worker_launch_config SET desired_state='running',
                        config_generation=config_generation+1 WHERE subscription_id={sub}''')
                generation, = map(int, control.query(f'''SELECT generation FROM lake_replication.native_registration
                    WHERE subscription_id={sub} AND running'''))
                assert control.query(f'''SELECT NOT has_function_privilege('{worker}',
                    'lake_replication.activate_native_snapshot(bigint,bigint,bigint,oid)','EXECUTE')''') == ['t']
                measurement, = map(json.loads, control.query(f'''SELECT to_jsonb(m)
                    FROM lake_replication.measure_native_keeper_input('{publication}') m''', timeout=90))
                assert measurement['input_status'] == 'within_limits'
                result = verify(control, dispatch, schema, worker, slot, sub, generation, sources, mirrors)
                state = result['snapshot_state']
                assert [measurement[k] for k in ('table_count', 'measured_rows', 'measured_input_bytes')] == [
                    state['table_count'], state['rows_copied'], state['input_bytes']]
                result['preflight'] = measurement
        finally:
            cleanup_control.query("SET statement_timeout='25s'; SET lock_timeout='5s'")
            cleanup(cleanup_control, schema, namespace, worker, slot, publication)
        result['cleanup_verified'] = True
        return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('conninfo', help='superuser keyword/value libpq connection to a disposable installed primary')
    args = parser.parse_args()
    if args.conninfo.startswith(('postgresql://', 'postgres://')) or '=' not in args.conninfo:
        parser.error('use keyword/value conninfo and keep passwords out of the command line')
    print(json.dumps(exercise(args.conninfo)))
