#!/usr/bin/env python3
"""Verify private installed keeper activation and CDC across 32 small heaps."""
import argparse
import json

from native_snapshot_installed_activation import (
    blocked_activation,
    blocked_copier,
    install_copier_pause,
    install_keeper_selector,
    install_test_calls,
    sql_literal,
    wait_for_cdc,
    wait_until,
)
from native_snapshot_mixed import (
    ACTIVATIONS,
    CHUNKS,
    KEEPERS,
    PROGRESS,
    RESERVATIONS,
    exercise,
    compare_current_rows,
    exact_rows,
)


TABLES = tuple(f'heap_{number:02}' for number in range(1, 33))
PAGE_SIZE = 1024


def seed(name):
    return f"VALUES (1::bigint,'{name} café'::text),(2,NULL),(3,'')"


def observe_activation(control, schema, sub, source_oids, mirrors):
    observation = f'{schema}.activation_observation'
    comparisons = '\n'.join(
        f'WHEN {oid} THEN {exact_rows(seed(name), mirror)}'
        for oid, name, mirror in zip(source_oids, TABLES, mirrors)
    )
    control.query(f'''CREATE TABLE {observation} (
        source_relation oid PRIMARY KEY, rows_exact boolean NOT NULL,
        staged_rows bigint NOT NULL, verified_rows bigint NOT NULL,
        staged_bytes bigint NOT NULL, verified_bytes bigint NOT NULL,
        staged_pages bigint NOT NULL, verified_pages bigint NOT NULL,
        terminal_rows integer NOT NULL, verified boolean NOT NULL,
        managed_receipt jsonb NOT NULL
    );
    CREATE FUNCTION {schema}.observe_fanout_activation() RETURNS trigger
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
    REVOKE ALL ON FUNCTION {schema}.observe_fanout_activation() FROM PUBLIC;
    CREATE CONSTRAINT TRIGGER observe_fanout_activation AFTER INSERT ON {ACTIVATIONS}
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.subscription_id={sub})
    EXECUTE FUNCTION {schema}.observe_fanout_activation()''')
    return observation


def verify_fanout(control, dispatch, schema, worker, slot, sub, generation, sources, mirrors):
    scope = f'lake_direct_{sub}'
    source_oids = [int(control.query(f"SELECT '{source}'::regclass::oid")[0]) for source in sources]
    assert source_oids == sorted(set(source_oids))
    install_test_calls(control, scope, worker, multi=True)
    install_keeper_selector(control, scope, worker, PAGE_SIZE)
    install_copier_pause(control, schema, sub, 0, source_oid=source_oids[-1])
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
        *(f'{oid}|3|1|t' for oid in source_oids[:-1]), f'{source_oids[-1]}|0|0|f',
    ]
    reservation, = map(json.loads, control.query(f'''SELECT to_jsonb(r) FROM {RESERVATIONS} r
        JOIN pg_replication_slots s ON s.slot_name=r.exporter_slot AND s.active_pid=r.exporter_pid
        WHERE r.attempt_id={attempt} AND s.temporary AND s.active'''))
    assert list(map(int, reservation['source_tables'])) == source_oids
    assert control.query(invisible) == ['t']
    assert json.loads(control.query(feedback)[0]) == before

    retained_changes = '\n'.join(f'''UPDATE {source} SET note='{name} retained' WHERE id=1 RETURNING id;
        DELETE FROM {source} WHERE id=2 RETURNING id;
        INSERT INTO {source} VALUES (4,NULL) RETURNING id;''' for name, source in zip(TABLES, sources))
    assert control.query(f'BEGIN; {retained_changes} COMMIT') == ['1', '2', '4'] * len(TABLES)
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
    target_oid_query = 'SELECT ' + ','.join(f"'{mirror}'::regclass::oid" for mirror in mirrors)
    target_oids, = control.query(target_oid_query)
    target_oids = list(map(int, target_oids.split('|')))
    assert len(set(target_oids)) == len(TABLES)
    receipts = list(map(json.loads, control.query(f'''SELECT to_jsonb(a) FROM {ACTIVATIONS} a
        WHERE subscription_id={sub} ORDER BY source_relation''')))
    observations = list(map(json.loads, control.query(f'''SELECT to_jsonb(o) FROM {observation} o
        ORDER BY source_relation''')))
    assert len(receipts) == len(observations) == len(TABLES)
    managed_receipt = dict(published_lsn=boundary, replay_floor=boundary, commits=0, publications=0)
    tables = {}
    for name, source_oid, target_oid, receipt, observed in zip(TABLES, source_oids, target_oids, receipts, observations):
        assert [receipt['attempt_id'], receipt['subscription_id'], receipt['generation'],
                receipt['slot_name'], int(receipt['source_relation']), int(receipt['target_relation'])] == [
            attempt, sub, generation, slot, source_oid, target_oid]
        assert receipt['published_lsn'] == receipt['replay_lsn'] == boundary
        assert int(observed['source_relation']) == source_oid
        assert observed['rows_exact'] and observed['verified'] and observed['managed_receipt'] == managed_receipt
        assert observed['staged_rows'] == observed['verified_rows'] == receipt['copied_rows'] == 3
        assert observed['staged_bytes'] == observed['verified_bytes'] == receipt['copied_bytes']
        assert observed['staged_pages'] == observed['verified_pages'] == 1 and observed['terminal_rows'] == 3
        tables[name] = dict(activation_receipt=receipt, activation_rows_exact=observed['rows_exact'],
                            staged_pages=observed['staged_pages'], verified_pages=observed['verified_pages'],
                            terminal_rows=observed['terminal_rows'])
    assert [snapshot[key] for key in ('table_count', 'snapshot_name', 'consistent_lsn',
                                      'rows_copied', 'input_bytes')] == [
        len(TABLES), snapshot_name, boundary, 3 * len(TABLES), sum(r['copied_bytes'] for r in receipts)]
    assert control.query(f'''SELECT source_relation,rows_copied,input_bytes FROM {scope}.snapshot_tables
        ORDER BY source_relation''') == [
        f'{r["source_relation"]}|{r["copied_rows"]}|{r["copied_bytes"]}' for r in receipts
    ]

    stages_removed = ' AND '.join(
        f"to_regclass('lake_replication.native_snapshot_stage_{attempt}_{oid}') IS NULL" for oid in source_oids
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
    retained_counts = compare_current_rows(control, sources, mirrors, (3,) * len(TABLES))
    new_changes = '\n'.join(f"INSERT INTO {source} VALUES (5,'{name} continued') RETURNING id;"
                            for name, source in zip(TABLES, sources))
    assert control.query(f'BEGIN; {new_changes} COMMIT') == ['5'] * len(TABLES)
    continued = wait_for_cdc(control, slot, 2, replay['published_lsn'])
    assert continued['generation'] == generation and continued['publications'] == 2
    final_counts = compare_current_rows(control, sources, mirrors, (4,) * len(TABLES))
    assert control.query(target_oid_query) == ['|'.join(map(str, target_oids))]
    final_slot, = map(json.loads, control.query(feedback))
    assert final_slot['active'] and final_slot['stats_reset'] == before['stats_reset']
    for name, retained, final in zip(TABLES, retained_counts, final_counts):
        tables[name].update(retained_rows=retained, final_rows=final, retained_rows_exact=True, final_rows_exact=True)
    return dict(subscription_id=sub, generation=generation, slot_name=slot, attempt_id=attempt,
                page_size=PAGE_SIZE, staged_tables_at_pause=len(TABLES) - 1, boundary=boundary,
                snapshot_name=snapshot_name, snapshot_state=snapshot, tables=tables,
                retained_slot_before=before, retained_slot_pending=pending, retained_slot_final=final_slot,
                replay=replay, continued=continued, keeper_cleanup_verified=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('conninfo', help='superuser keyword/value libpq connection to a disposable installed primary')
    args = parser.parse_args()
    if args.conninfo.startswith(('postgresql://', 'postgres://')) or '=' not in args.conninfo:
        parser.error('use keyword/value conninfo and keep passwords out of the command line')
    print(json.dumps(exercise(args.conninfo, TABLES, tuple(map(seed, TABLES)),
                              ('bigint',) * len(TABLES), verify_fanout)))
