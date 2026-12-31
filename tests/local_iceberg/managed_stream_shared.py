#!/usr/bin/env python3
"""Exercise shared native resource admission, spill pressure and WAL replay."""
import argparse
from contextlib import closing
import json
import posixpath
import re
import sys

from managed_native import ManagedNative
from managed_native_streaming import ManagedStreaming
from session import Session


class ManagedStreamShared(ManagedStreaming):
    check_monitor = True
    spill_root = '/tmp/managed-stream-shared'
    names = ('shared_a', 'shared_b')
    rows = 1536
    buffer_bytes = 8 << 20

    def __init__(self, *, incremental=False):
        super().__init__()
        self.incremental = incremental

    def provenance(self):
        ManagedNative.provenance(self)
        self.evidence['scope'] = __doc__
        self.evidence['incremental'] = self.incremental
        self.evidence['unqualified'].extend(['public streaming configuration', 'streaming retry exhaustion'])

    def shared_settings(self):
        settings = dict(root=self.spill_root + '/data', registry=self.spill_root + '/registry',
                        subscription_bytes=8 << 20, filesystem_bytes=6 << 20,
                        extent_bytes=4 << 20, step_bytes=4 << 20, min_free_bytes=64 << 20)
        if self.incremental:
            settings.update(filesystem_bytes=5 << 19, step_bytes=1 << 20)
        self.command(self.container + ['mkdir', '-m', '0700', self.spill_root,
                                       settings['root'], settings['registry']])
        for key in ('root', 'registry'):
            device, inode = self.command(self.container + ['stat', '-c', '%d %i', settings[key]]).stdout.split()
            settings[f'{key}_device'] = int(device)
            settings[f'{key}_inode'] = int(inode)
        self.evidence['spill_settings'] = settings
        return settings

    def exact(self, name):
        self.wait(f'''SELECT NOT EXISTS (
            (TABLE public.{name}_rows EXCEPT ALL TABLE {name}_mirror.{name}_rows)
            UNION ALL
            (TABLE {name}_mirror.{name}_rows EXCEPT ALL TABLE public.{name}_rows))''', 't', timeout=90)

    def stop_capture(self, name):
        self.sql(f'ALTER SUBSCRIPTION {name} DISABLE')
        self.wait(f"SELECT NOT active FROM pg_replication_slots WHERE slot_name='{name}'", 't')

    def provision(self, name, settings):
        self.sql(f'''
            CREATE ROLE {name}_source LOGIN REPLICATION;
            CREATE ROLE {name}_worker LOGIN;
            ALTER ROLE {name}_source IN DATABASE capture SET logical_decoding_work_mem='64kB';
            CREATE TABLE {name}_rows (id bigint PRIMARY KEY, note text NOT NULL);
            INSERT INTO {name}_rows VALUES (1,'{name} snapshot');
            CREATE PUBLICATION {name}_pub FOR TABLE {name}_rows;
            GRANT SELECT ON {name}_rows TO {name}_source,{name}_worker;
        ''')
        self.command(self.container + ['sh', '-ec', 'umask 077; cat > "$1"', 'credentials', f'/tmp/{name}.env'],
                     input=f'LAKE_DESTINATION_USER={name}_worker\nLAKE_DESTINATION_TLS_MODE=disable\n')
        self.sql(f'''
            CREATE SUBSCRIPTION {name} CONNECTION
              'host=127.0.0.1 port=5432 dbname=capture user={name}_source sslmode=disable'
              PUBLICATION {name}_pub WITH (lake_target='iceberg', lake_native_worker='{name}_worker',
                  lake_target_schema='{name}_mirror', lake_credential_file='/tmp/{name}.env')
        ''')
        self.exact(name)
        self.wait(f"SELECT active FROM pg_replication_slots WHERE slot_name='{name}'", 't')
        subscription = int(self.value(f"SELECT subscription_id FROM lake_replication.native_registration "
                                      f"WHERE slot_name='{name}'"))
        self.wait_feedback(subscription)
        self.stop_capture(name)
        scope = f'lake_direct_{subscription}'
        self.check(f'{name} has its own source, publication, target and worker bindings', self.value(f'''
            SELECT n.source_tables=ARRAY['public.{name}_rows'::regclass::oid]
               AND n.publication='{name}_pub' AND n.target_schema='{name}_mirror'
               AND n.worker_oid=w.oid AND w.rolcanlogin AND NOT w.rolsuper AND NOT w.rolreplication
               AND s.rolcanlogin AND s.rolreplication AND NOT s.rolsuper
            FROM lake_replication.native_registration n
            JOIN pg_roles w ON w.rolname='{name}_worker'
            JOIN pg_roles s ON s.rolname='{name}_source'
            WHERE n.subscription_id={subscription}
        '''), 't')
        selector = f'{scope}.stream_settings()'
        self.sql(f'''
            CREATE FUNCTION {selector} RETURNS jsonb LANGUAGE sql STABLE
              SET search_path=pg_catalog,pg_temp AS $$ SELECT '{json.dumps(settings)}'::jsonb $$;
            REVOKE ALL ON FUNCTION {selector} FROM PUBLIC;
        ''')
        calls = (selector, f'{scope}.stream_begin(pg_lsn)', f'{scope}.stream_apply(jsonb)',
                 f'{scope}.stream_finish(pg_lsn,pg_lsn,pg_lsn,bigint,bigint,bigint,text)',
                 f'{scope}.stream_advance(pg_lsn)', f'{scope}.stream_retire(bigint)',
                 f'{scope}.stream_predecessor(bigint,bigint)')
        return subscription, calls

    def grant_streaming(self, name, other, calls):
        signatures = ', '.join(f"('{signature}'::regprocedure)" for signature in calls)
        self.check(f'{name} streaming calls require explicit grants', self.value(f'''
            SELECT bool_and(NOT has_function_privilege('{name}_worker',f.oid,'EXECUTE'))
            FROM (VALUES {signatures}) f(oid)
        '''), 't')
        self.sql(f"GRANT EXECUTE ON FUNCTION {', '.join(calls)} TO {name}_worker")
        self.check(f'{name} streaming calls are owner-controlled and scoped to its worker', self.value(f'''
            SELECT bool_and(p.proowner=n.nspowner AND p.proowner=e.extowner
                AND has_function_privilege('{name}_worker',p.oid,'EXECUTE')
                AND NOT has_function_privilege('{other}_worker',p.oid,'EXECUTE')
                AND NOT has_function_privilege('local_worker',p.oid,'EXECUTE'))
            FROM (VALUES {signatures}) f(oid)
            JOIN pg_proc p ON p.oid=f.oid JOIN pg_namespace n ON n.oid=p.pronamespace
            JOIN pg_extension e ON e.extname='lake_replication'
        '''), 't')

    def status(self, phase):
        state = json.loads(self.value('''
            SELECT json_object_agg(subscription_name, to_jsonb(status)) FROM (
                SELECT subscription_name, generation, supervisor_pid, native_sample_pid, slot_active,
                       service_state, total_failures, native_failure, streaming_enabled,
                       spill_charged_bytes, spill_reservations, spill_filesystem_charged_bytes,
                       spill_filesystem_limit_bytes, spill_sample_at, replay_floor, confirmed_flush_lsn
                FROM lake_replication.native_subscription_status
                WHERE subscription_name IN ('shared_a','shared_b')
            ) status
        '''))
        self.evidence.setdefault('spill_status', {})[phase] = state
        return state

    def wait_sample(self, name, own, total, limit):
        self.wait(f'''
            SELECT streaming_enabled AND slot_active AND spill_sample_at IS NOT NULL
               AND spill_charged_bytes {own} AND spill_filesystem_charged_bytes {total}
               AND spill_filesystem_limit_bytes={limit}
            FROM lake_replication.native_subscription_status WHERE subscription_name='{name}'
        ''', 't')

    def set_resource_limits(self, running, buffer_bytes):
        self.sql(f'SELECT lake_replication.set_native_resource_limits({running},{buffer_bytes})')

    def reservations(self):
        return json.loads(self.value('''
            SELECT json_build_array(reserved_subscriptions,reserved_cdc_buffer_bytes)
            FROM lake_replication.native_resource_limits WHERE id
        '''))

    def admission_state(self, subscription):
        return json.loads(self.value(f'''
            SELECT json_build_object('generation',c.config_generation,'desired_state',c.desired_state,
                'running',n.running,'cdc_buffer_bytes',n.cdc_buffer_bytes,
                'slot',json_build_object('name',r.slot_name,'plugin',r.plugin,'active',r.active,
                    'temporary',r.temporary,'restart_lsn',r.restart_lsn,
                    'confirmed_flush_lsn',r.confirmed_flush_lsn,'invalidation_reason',r.invalidation_reason),
                'receipt',to_jsonb(s))
            FROM lake_replication.worker_launch_config c
            JOIN lake_replication.native_registration n USING (subscription_id)
            JOIN lake_direct_{subscription}.stream s ON s.slot_name=n.slot_name
            JOIN pg_replication_slots r ON r.slot_name=n.slot_name
            WHERE c.subscription_id={subscription}
        '''))

    def exercise_resource_admission(self, a, b, settings):
        buffer_bytes = self.buffer_bytes
        spill_limit = settings['filesystem_bytes']
        self.check('both stopped subscriptions release their reservations', self.reservations(), [0, 0])
        self.sql('ALTER SUBSCRIPTION shared_a ENABLE')
        self.wait_sample('shared_a', '=0', '=0', spill_limit)
        self.sql("INSERT INTO shared_a_rows VALUES (2,'published while B waits for capacity'); "
                 "INSERT INTO shared_b_rows VALUES (2,'retained while B waits for capacity')")
        self.exact('shared_a')
        self.wait_feedback(a)
        stopped = self.admission_state(b)
        self.check('B starts with a stopped generation and an inactive persistent slot',
                   (stopped['desired_state'], stopped['running'], stopped['cdc_buffer_bytes'],
                    stopped['slot']['active'], stopped['slot']['temporary']),
                   ('stopped', False, buffer_bytes, False, False))
        active_pid = self.value("SELECT active_pid FROM pg_replication_slots WHERE slot_name='shared_a'")

        for reason, running, ceiling in (('running count', 1, 2 * buffer_bytes),
                                         ('CDC buffer bytes', 2, 2 * buffer_bytes - 1)):
            self.set_resource_limits(running, ceiling)
            refused = self.sql('ALTER SUBSCRIPTION shared_b ENABLE', required=False)
            self.check(f'aggregate {reason} refuses B with SQLSTATE 53000',
                       refused.returncode != 0 and '53000:' in refused.stderr, True)
            self.check(f'{reason} refusal leaves A as the sole reservation', self.reservations(), [1, buffer_bytes])
            self.check(f'{reason} refusal preserves B launch state, slot and receipt', self.admission_state(b), stopped)

        self.check('both refusals leave A decoding with the same sender',
                   self.value("SELECT active_pid FROM pg_replication_slots WHERE slot_name='shared_a'"), active_pid)
        self.check('B retains its pending source row without publishing',
                   self.value('SELECT count(*) FROM shared_b_mirror.shared_b_rows WHERE id=2'), '0')
        self.stop_capture('shared_a')
        self.check('stopping A releases both resources', self.reservations(), [0, 0])
        self.sql('ALTER SUBSCRIPTION shared_b ENABLE')
        self.wait_sample('shared_b', '=0', '=0', spill_limit)
        self.check('B retries successfully under the same byte ceiling', self.reservations(), [1, buffer_bytes])
        self.exact('shared_b')
        self.wait_feedback(b)
        resumed = self.admission_state(b)
        self.check('B publishes the retained row and advances feedback',
                   (resumed['receipt']['commits'] - stopped['receipt']['commits'],
                    resumed['slot']['confirmed_flush_lsn'] != stopped['slot']['confirmed_flush_lsn']), (1, True))
        self.stop_capture('shared_b')
        self.check('stopping B releases both resources again', self.reservations(), [0, 0])
        self.set_resource_limits(2, 2 * buffer_bytes)

    def spill_claims(self):
        return sorted(self.command(self.container + ['find', self.spill_root + '/data',
                      '-mindepth', '1', '-maxdepth', '1', '-name', 'spill-*', '-printf', '%f\n']).stdout.splitlines())

    def supervisor_log(self, name, subscription):
        directory = self.value("SELECT coalesce(nullif(current_setting('lake_replication.log_directory',true),''),"
                               "current_setting('data_directory') || '/lake_replication_logs')")
        database_oid = self.value('SELECT oid FROM pg_database WHERE datname=current_database()')
        path = posixpath.join(directory, f'lake_replication_db{database_oid}_{subscription}_supervisor.log')
        log = self.command(self.container + ['cat', path], required=False).stdout
        (self.output / f'{name}-supervisor.log').write_text(log)
        return log

    def insert_rows(self, name, start=0, stop=None):
        if stop is None:
            stop = self.rows
        return f'''INSERT INTO {name}_rows
            SELECT i,repeat(md5('{name}' || i::text),32)
            FROM generate_series({1000 + start},{999 + stop}) i'''

    def exercise_pressure(self, a, b, settings):
        limit, step = settings['filesystem_bytes'], settings['step_bytes']
        unit = int(self.command(self.container + ['stat', '-f', '-c', '%S', settings['root']]).stdout)
        # The ledger rounds capacity to the block size and charges two metadata blocks.
        first_charge = ((step + unit - 1) // unit + 2) * unit
        capacity = 2 * step if self.incremental else step
        expected_charge = ((capacity + unit - 1) // unit + 2) * unit
        scope_a, scope_b = f'lake_direct_{a}', f'lake_direct_{b}'
        for name in self.names:
            self.sql(f'ALTER SUBSCRIPTION {name} ENABLE')
            self.wait_sample(name, '=0', '=0', limit)
            self.check(f'{name} slot is decoded by its source login', self.value(f'''
                SELECT a.usename='{name}_source' AND r.plugin='pgoutput' AND NOT r.temporary
                FROM pg_replication_slots r JOIN pg_stat_activity a ON a.pid=r.active_pid
                WHERE r.slot_name='{name}'
            '''), 't')
        for subscription in (a, b):
            self.wait_feedback(subscription)
        self.check('both active streaming subscriptions fit at the configured ceilings',
                   self.reservations(), [2, 2 * self.buffer_bytes])
        initial = self.status('before pressure')
        before_a = self.progress(scope_a, 'A before pressure')
        before_b = self.progress(scope_b, 'B before pressure')
        digest_b = f'SELECT last_digest FROM {scope_b}.stream'
        before_digest = self.value(digest_b)
        # Include the current child's start. Two failed attempts guarantee
        # one replacement has started, while the next may still be in backoff.
        first_start = (f'direct_started pid={initial["shared_b"]["native_sample_pid"]} '
                       f'streaming=1 replay_lsn={before_b["replay"]}')
        b_log_offset = self.supervisor_log('shared_b', b).rindex(first_start)

        with closing(Session(self.sql_args())) as writer:
            xid_a, = writer.query('BEGIN; SELECT pg_current_xact_id()::xid::text')
            if self.incremental:
                split = 512
                writer.query(self.insert_rows('shared_a', stop=split))
                self.wait_sample('shared_a', f'={first_charge}', f'={first_charge}', limit)
                self.wait_sample('shared_b', '=0', f'={first_charge}', limit)
                first = self.status('A holds the first step')['shared_a']
                first_claims = self.spill_claims()
                self.check('A reserves one step with room for B on the filesystem',
                           (first['spill_charged_bytes'], first['spill_reservations'],
                            len(first_claims), 2 * first_charge <= limit),
                           (first_charge, 1, 1, True))
                first_inode = self.command(self.container + ['stat', '-c', '%i',
                                           f'{settings["root"]}/{first_claims[0]}']).stdout.strip()
                writer.query(self.insert_rows('shared_a', start=split))
            else:
                writer.query(self.insert_rows('shared_a'))
            self.wait_sample('shared_a', f'={expected_charge}', f'={expected_charge}', limit)
            self.wait_sample('shared_b', '=0', f'={expected_charge}', limit)
            held = self.status('A holds spill, B sees shared charge')
            charge = held['shared_a']['spill_charged_bytes']
            self.check('both workers report one A reservation that leaves too little room for B',
                       (held['shared_a']['spill_filesystem_charged_bytes'],
                        held['shared_b']['spill_filesystem_charged_bytes'],
                        held['shared_a']['spill_reservations'], held['shared_b']['spill_reservations'],
                        charge <= limit < charge + first_charge and charge <= settings['subscription_bytes']),
                       (expected_charge, expected_charge, 1, 0, True))
            warning = self.verify_monitor('warning', 1, 'shared_b')
            wal = warning['native_wal']
            slots = warning['subscriptions']
            # Use one sampled WAL position. Per-row distances can be sampled
            # later during the statement if another backend generates WAL.
            distances = [int(self.value(f"SELECT pg_wal_lsn_diff('{warning['wal']['current_lsn']}',"
                                        f"'{row['restart_lsn']}')")) for row in slots]
            self.check('native WAL retention counts overlapping ranges once',
                       (wal['complete'], wal['database'], len(slots), wal['retained_wal_bytes']),
                       (True, 'capture', 2, max(distances)))
            self.check('native WAL report identifies every slot at the oldest restart position',
                       sorted(row['slot_name'] for row in wal['limiting_slots']),
                       sorted(row['slot_name'] for row in slots if row['restart_lsn'] == wal['oldest_restart_lsn']))
            self.check('packaged monitor detects shared pressure before B attempts to reserve',
                       sorted(issue['scope'] for issue in warning['issues']
                              if issue['reason'] == 'spill filesystem limit cannot fit another extent'),
                       list(self.names))
            critical = self.verify_monitor('critical', 2, 'shared_b', '--native-wal-critical-bytes', '1')
            self.check('retained WAL alert takes priority over shared spill warnings',
                       [issue['level'] for issue in critical['issues'] if issue['scope'] == 'native_wal'],
                       ['critical'])
            claims = self.spill_claims()
            self.evidence['held_claims'] = claims
            self.check('the shared root contains exactly the open A transaction claim',
                       len(claims) == 1 and re.search(rf'-{a}-[0-9a-f]+-\d+-{xid_a}-', claims[0]) is not None, True)
            if self.incremental:
                grown_inode = self.command(self.container + ['stat', '-c', '%i',
                                           f'{settings["root"]}/{claims[0]}']).stdout.strip()
                self.evidence['growth_claims'] = {
                    'initial': first_claims[0], 'grown': claims[0], 'inode': grown_inode,
                }
                self.check('A grows its existing reservation by one step before B writes',
                           (claims[0], grown_inode, charge - first['spill_charged_bytes']),
                           (f'{first_claims[0].rsplit("-", 2)[0]}-{capacity}-{expected_charge}',
                            first_inode, expected_charge - first_charge))
            sizes = self.command(self.container + ['find', f'{settings["root"]}/{claims[0]}',
                                 '-maxdepth', '1', '-type', 'f', '-size', '+0c', '-printf', '%s\n']).stdout.splitlines()
            self.check('the open A claim contains a materialized spill payload', bool(sizes), True)

            with closing(Session(self.sql_args())) as second:
                xid_b, = second.query('BEGIN; SELECT pg_current_xact_id()::xid::text')
                second.query(self.insert_rows('shared_b') + '; COMMIT')
            self.check('B source transaction is committed while A is open',
                       self.value('SELECT count(*) FROM shared_b_rows WHERE id>=1000'), str(self.rows))
            self.wait(f'''SELECT total_failures >= {initial['shared_b']['total_failures'] + 2}
                FROM lake_replication.native_subscription_status WHERE subscription_id={b}''', 't', timeout=25)
            pressured = self.status('B retried under pressure')
            retry_log = self.supervisor_log('shared_b', b)[b_log_offset:]
            self.check('B repeatedly starts at the durable replay floor and hits the reservation limit',
                       (retry_log.count('spill reservation limit exceeded') >= 2,
                        len(set(re.findall(rf'^direct_started pid=(\d+) streaming=1 replay_lsn={re.escape(before_b["replay"])}$',
                                           retry_log, re.M))) >= 2), (True, True))
            self.check('A stays active and retains its claim while B retries',
                       (pressured['shared_a']['native_sample_pid'], pressured['shared_a']['slot_active'], self.spill_claims()),
                       (initial['shared_a']['native_sample_pid'], True, claims))
            self.check('B retries under the same supervisor and generation',
                       tuple(pressured['shared_b'][key] for key in ('supervisor_pid', 'generation', 'native_failure')),
                       (initial['shared_b']['supervisor_pid'], initial['shared_b']['generation'], None))
            self.check('B refusal preserves its durable receipt and WAL feedback',
                       (self.progress(scope_b, 'B under pressure'), self.value(digest_b)), (before_b, before_digest))
            self.check('neither mirror contains transaction rows under pressure', self.value('''
                SELECT NOT EXISTS (SELECT FROM shared_a_mirror.shared_a_rows WHERE id>=1000)
                   AND NOT EXISTS (SELECT FROM shared_b_mirror.shared_b_rows WHERE id>=1000)
            '''), 't')
            writer.query('COMMIT')

        self.exact('shared_a')
        self.exact('shared_b')
        self.wait_feedback(a)
        self.wait_feedback(b)
        self.wait_sample('shared_a', '=0', '=0', limit)
        self.wait_sample('shared_b', '=0', '=0', limit)
        recovered = self.status('after automatic recovery')
        self.verify_monitor('ok', 0, 'shared_b')
        for name, scope, before, xid, subscription in (('shared_a', scope_a, before_a, xid_a, a),
                                                       ('shared_b', scope_b, before_b, xid_b, b)):
            final = self.progress(scope, f'{name} after recovery')
            self.check(f'{name} publishes one streamed receipt and acknowledges its WAL',
                       (final['commits'] - before['commits'], final['publications'] - before['publications'],
                        final['chunks'] > 0, final['published'] != before['published'],
                        final['replay'], final['feedback']), (1, 1, True, True, final['published'], final['published']))
            self.check(f'{name} commits all rows from the original streamed transaction',
                       f'direct_large_published xid={xid} rows={self.rows} ' in self.supervisor_log(name, subscription), True)
            self.check(f'{name} keeps its supervisor and generation through recovery',
                       tuple(recovered[name][key] for key in ('supervisor_pid', 'generation', 'native_failure')),
                       (initial[name]['supervisor_pid'], initial[name]['generation'], None))
        self.check('automatic replay replaces the B capture child',
                   recovered['shared_b']['native_sample_pid'] != initial['shared_b']['native_sample_pid'], True)
        self.check('shared ledger retains no spill claims after both publications', self.spill_claims(), [])
        self.check('both native subscriptions publish without journal staging', self.value(f'''
            SELECT NOT EXISTS (SELECT FROM lake_replication.transactions WHERE subscription_id IN ({a},{b}))
               AND NOT EXISTS (SELECT FROM lake_replication.streamed_transactions WHERE subscription_id IN ({a},{b}))
        '''), 't')

    def exercise(self):
        self.step('install the fresh bundle', self.install)
        self.step('start an explicit journaled subscription', self.setup)
        settings = self.shared_settings()
        a, calls_a = self.provision('shared_a', settings)
        b, calls_b = self.provision('shared_b', settings)
        self.grant_streaming('shared_a', 'shared_b', calls_a)
        self.grant_streaming('shared_b', 'shared_a', calls_b)
        try:
            self.step('exercise aggregate native resource admission',
                      lambda: self.exercise_resource_admission(a, b, settings))
            self.step('exercise shared spill quota and automatic replay', lambda: self.exercise_pressure(a, b, settings))
        finally:
            self.supervisor_log('shared_a', a)
            self.supervisor_log('shared_b', b)
        for name, subscription in zip(self.names, (a, b)):
            self.sql(f'DROP SUBSCRIPTION {name}')
            self.wait(f'''
                SELECT NOT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name='{name}')
                   AND NOT EXISTS (SELECT FROM lake_replication.native_registration WHERE subscription_id={subscription})
                   AND NOT EXISTS (SELECT FROM lake_replication.native_target_identity WHERE subscription_id={subscription})
                   AND NOT EXISTS (SELECT FROM lake_replication.service_status WHERE subscription_id={subscription})
                   AND to_regnamespace('lake_direct_{subscription}') IS NULL
            ''', 't')
            self.exact(name)
        self.check('dropping both subscriptions leaves no spill claims', self.spill_claims(), [])
        self.check('dropping both subscriptions releases both reservations', self.reservations(), [0, 0])
        self.step('journaled subscription continues publishing', self.journal_continues)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--incremental', action='store_true',
                        help='observe A grow its reservation before it blocks B')
    sys.exit(ManagedStreamShared(incremental=parser.parse_args().incremental).run())
