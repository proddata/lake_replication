#!/usr/bin/env python3
"""Exercise installed native streaming replay and abandoned spill cleanup."""
from contextlib import closing, contextmanager
import argparse
import json
import posixpath
import re
import select
import subprocess
import sys
import time

from managed_native import ManagedNative
from managed_native_streaming import ManagedStreaming
from session import Session


class ManagedStreamCrash(ManagedStreaming):
    spill_root = '/tmp/managed-stream-crash'
    spill_step = 1 << 20

    def __init__(self, *, kill_supervisor=False, drop=False, configured=False, trusted_install=False):
        super().__init__()
        self.kill_supervisor = kill_supervisor
        self.drop = drop
        self.configured = configured
        self.trusted_install = trusted_install
        if trusted_install and (self.candidate_image or not configured or not drop):
            raise ValueError('trusted installation requires the configured development drop fixture')

    def owner_sql(self, statement):
        args = self.sql_args()
        args[args.index('-U') + 1] = 'spill_extension_owner'
        return self.command(args, input=statement)

    def install(self, *, fresh_database=False):
        super().install(fresh_database=fresh_database)
        if not self.trusted_install:
            return
        self.prepare_trusted_overlay()
        self.sql("""DROP EXTENSION lake_replication;
            CREATE ROLE spill_extension_owner LOGIN IN ROLE lake_replication_admin;
            GRANT CREATE ON DATABASE capture TO spill_extension_owner;
            ALTER ROLE spill_extension_owner IN DATABASE capture
                SET extension_control_path='/opt/lake-trusted-test:$system'""")
        try:
            self.owner_sql("CREATE EXTENSION lake_replication WITH SCHEMA public VERSION '0.1.0-beta.5'")
        finally:
            self.sql("ALTER ROLE spill_extension_owner IN DATABASE capture RESET extension_control_path")
        self.check('customer owns extension while provider owns spill helpers', self.value("""
            SELECT e.extowner='spill_extension_owner'::regrole AND NOT customer.rolsuper
                AND provider.rolsuper AND p.proowner=n.nspowner
            FROM pg_extension e JOIN pg_roles customer ON customer.oid=e.extowner
            JOIN pg_proc p ON p.oid='lake_replication.native_spill_cleanup_pending()'::regprocedure
            JOIN pg_namespace n ON n.oid=p.pronamespace JOIN pg_roles provider ON provider.oid=p.proowner
            WHERE e.extname='lake_replication'"""), 't')

    def exercise(self):
        super().exercise()
        if self.trusted_install:
            self.sql('DROP SUBSCRIPTION local_iceberg')
            self.owner_sql('DROP EXTENSION lake_replication')
            self.check('owner can remove the extension after spill and journal cleanup',
                       self.value("SELECT to_regnamespace('lake_replication') IS NULL"), 't')
            self.equal()

    def provenance(self):
        ManagedNative.provenance(self)
        self.evidence['scope'] = __doc__
        self.evidence['kill_target'] = 'supervisor' if self.kill_supervisor else 'capture'
        self.evidence['drop'] = self.drop
        self.evidence['configured'] = self.configured
        if self.trusted_install:
            self.evidence['scope'] = 'Trusted control overlay with customer-owned extension and provider-managed spill cleanup'
            self.evidence['unqualified'].append('hosted trusted installation')
        if not self.configured:
            self.evidence['unqualified'].append('public streaming configuration')
        self.evidence['unqualified'].append('multiple concurrent streaming subscriptions')

    def step(self, name, action):
        if self.drop and name == 'restart terminated worker and recover':
            name = 'abandon a grown spill claim and disable capture'
        return super().step(name, action)

    def stop_and_verify(self):
        ManagedNative.stop_and_verify(self)
        subscription = int(self.value("""
            SELECT subscription_id FROM lake_replication.native_registration WHERE slot_name='managed_native'
        """))
        self.wait_feedback(subscription)
        self.start_floor = json.loads(self.evidence['native_progress'])['replay_floor']
        if self.configured:
            self.configure_streaming(subscription)
            return
        scope = f'lake_direct_{subscription}'
        root = self.spill_root + '/data'
        registry = self.spill_root + '/registry'
        self.command(self.container + ['mkdir', '-m', '0700', self.spill_root, root, registry])
        settings = dict(root=root, registry=registry, extent_bytes=4 << 20, step_bytes=self.spill_step)
        for key in ('root', 'registry'):
            device, inode = self.command(self.container + ['stat', '-c', '%d %i', settings[key]]).stdout.split()
            settings[f'{key}_device'] = int(device)
            settings[f'{key}_inode'] = int(inode)

        selector = f'{scope}.stream_settings()'
        calls = (selector, f'{scope}.stream_begin(pg_lsn)', f'{scope}.stream_apply(jsonb)',
                 f'{scope}.stream_finish(pg_lsn,pg_lsn,pg_lsn,bigint,bigint,bigint,text)',
                 f'{scope}.stream_advance(pg_lsn)', f'{scope}.stream_retire(bigint)',
                 f'{scope}.stream_predecessor(bigint,bigint)')
        self.sql(f"""
            BEGIN;
            ALTER ROLE local_source IN DATABASE capture SET logical_decoding_work_mem='64kB';
            CREATE FUNCTION {selector} RETURNS jsonb LANGUAGE sql STABLE
              SET search_path=pg_catalog,pg_temp AS $$ SELECT '{json.dumps(settings)}'::jsonb $$;
            REVOKE ALL ON FUNCTION {selector} FROM PUBLIC;
            GRANT EXECUTE ON FUNCTION {', '.join(calls)} TO native_worker;
            COMMIT;
        """)
        self.evidence['spill_settings'] = settings
        self.check('the private streaming selector is owned by the control schema owner', self.value(f"""
            SELECT p.proowner=n.nspowner AND has_function_privilege('native_worker',p.oid,'EXECUTE')
               AND NOT has_function_privilege('local_worker',p.oid,'EXECUTE')
            FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
            WHERE p.oid='{selector}'::regprocedure
        """), 't')

    def supervisor_log_path(self, subscription):
        database_oid = int(self.value('SELECT oid FROM pg_database WHERE datname=current_database()'))
        log_directory = self.value("SELECT coalesce(nullif(current_setting('lake_replication.log_directory',true),''),"
                                   "current_setting('data_directory') || '/lake_replication_logs')")
        return posixpath.join(log_directory, f'lake_replication_db{database_oid}_{subscription}_supervisor.log')

    def check_config_refused(self, label, sql, code):
        result = self.sql(sql, required=False)
        error = re.search(r'^ERROR:\s+([0-9A-Z]{5}):', result.stderr, re.M)
        self.check(label, error[1] if result.returncode and error else result.stderr.strip(), code)

    def streaming_grants(self, scope, role):
        return self.value(f"""
            SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
            WHERE n.nspname='{scope}' AND p.proname IN ('stream_settings','stream_begin',
                'stream_apply','stream_finish','stream_advance','stream_retire','stream_predecessor')
                AND has_function_privilege('{role}',p.oid,'EXECUTE')
        """)

    def configure_streaming(self, subscription):
        scope = f'lake_direct_{subscription}'
        selector = f'{scope}.stream_settings()'
        configure = 'lake_replication.configure_native_streaming'
        admin = 'SET SESSION AUTHORIZATION stream_operator;'
        worker = 'SET SESSION AUTHORIZATION native_worker;'
        options = dict(step_bytes=self.spill_step, extent_bytes=4 << 20, subscription_bytes=32 << 20,
                       filesystem_bytes=128 << 20, min_free_bytes=64 << 20)
        enable = f"SELECT {configure}({subscription},true,'{json.dumps(options)}'::jsonb)"
        data_directory = self.value("SHOW data_directory")
        self.spill_root = posixpath.join(data_directory, 'lake_replication_spill')
        self.supervisor_log = self.supervisor_log_path(subscription)
        log = self.read_supervisor_log()
        self.check('fresh native capture starts without streaming',
                   bool(re.search(r'^direct_started pid=\d+$', log, re.M)) and 'streaming=1' not in log, True)
        self.check('fresh native worker has no streaming grants', self.streaming_grants(scope, 'native_worker'), '0')
        self.check('fresh native capture does not provision spill storage',
                   self.command(self.container + ['test', '!', '-e', self.spill_root], required=False).returncode, 0)
        self.sql("""
            CREATE ROLE stream_operator;
            GRANT lake_replication_admin TO stream_operator;
            ALTER ROLE local_source IN DATABASE capture SET logical_decoding_work_mem='64kB';
        """)
        self.check_config_refused('native worker cannot change streaming configuration', worker + enable, '42501')
        self.check_config_refused(
            'native worker cannot install a spill selector',
            worker + f'CREATE FUNCTION {selector} RETURNS jsonb LANGUAGE sql AS $$ SELECT NULL::jsonb $$', '42501')
        self.check_config_refused('administrator cannot supply a spill path',
                                  admin + f"""SELECT {configure}({subscription},true,'{{"root":"/tmp"}}'::jsonb)""",
                                  '22023')

        self.wait(f"""SELECT state='stopped' AND supervisor_pid IS NULL
            FROM lake_replication.service_status WHERE subscription_id={subscription}""", 't')
        generation_query = f'''SELECT generation FROM lake_replication.native_registration
            WHERE subscription_id={subscription}'''
        generation = self.value(generation_query)
        owner = self.owner(subscription, generation)
        self.check_config_refused('administrator cannot bypass the controller to provision storage',
                                  admin + 'SELECT lake_replication.provision_native_spill(1,1024,1024)', '42501')
        self.check_config_refused('rounded first step and metadata must fit before provisioning',
                                  admin + f"""SELECT {configure}({subscription},true,
                                      '{{"step_bytes":4096,"filesystem_bytes":4096}}'::jsonb)""", '22023')
        self.check('rejected settings create no spill tree',
                   self.command(self.container + ['test', '!', '-e', self.spill_root], required=False).returncode, 0)
        self.sql(admin + enable)
        settings = json.loads(self.value(f'SELECT {selector}'))
        self.check('selector retains the configured spill limits', {key: settings[key] for key in options}, options)
        self.check('the configured selector is owned by the control schema owner', self.value(f"""
            SELECT p.proowner=n.nspowner FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
            WHERE p.oid='{selector}'::regprocedure
        """), 't')
        self.check('the assigned worker can execute the streaming calls', self.streaming_grants(scope, 'native_worker'), '7')
        self.check('the journaled worker cannot execute the streaming calls', self.streaming_grants(scope, 'local_worker'), '0')

        postgres_uid = self.command(self.container + ['id', '-u']).stdout.strip()
        for key, path in ((None, self.spill_root), ('root', self.spill_root + '/data'),
                          ('registry', self.spill_root + '/registry')):
            uid, mode, device, inode, kind = self.command(
                self.container + ['stat', '-c', '%u %a %d %i %F', path]).stdout.strip().split(maxsplit=4)
            self.check(f'provisioned directory is private at {path}', (uid, mode, kind), (postgres_uid, '700', 'directory'))
            if key:
                self.check(f'selector records the directory identity at {path}',
                           (settings[key], settings[f'{key}_device'], settings[f'{key}_inode']),
                           (path, int(device), int(inode)))

        self.sql(admin + f'SELECT {configure}({subscription},false)')
        self.check('disabling streaming revokes the assigned worker grants', self.streaming_grants(scope, 'native_worker'), '0')
        # No worker has used this fresh tree. A same-owner, same-mode directory
        # at the right path must not be accepted in place of the pinned inode.
        registry = settings['registry']
        saved = registry + '.original'
        marker = self.spill_root + '.identity'
        identity = self.command(self.container + ['stat', '-c', '%u %a %h %F', marker]).stdout.strip()
        self.check('spill identity marker is private and singly linked', identity,
                   f'{postgres_uid} 600 1 regular file')
        self.command(self.container + ['mv', '-T', registry, saved])
        try:
            self.command(self.container + ['mkdir', '-m', '0700', registry])
            try:
                self.check_config_refused('replacement registry inode blocks reconfiguration', admin + enable, '55000')
                self.check('rejected registry leaves streaming disabled', self.streaming_grants(scope, 'native_worker'), '0')
            finally:
                self.command(self.container + ['rmdir', registry])
        finally:
            self.command(self.container + ['mv', '-T', saved, registry])
        self.sql(admin + enable)
        self.check('re-enabling streaming reuses the spill binding', json.loads(self.value(f'SELECT {selector}')), settings)
        self.check('re-enabling streaming preserves the stopped generation identity',
                   (self.value(generation_query), self.owner(subscription, generation)), (generation, owner))
        self.check('re-enabling streaming restores the assigned worker grants', self.streaming_grants(scope, 'native_worker'), '7')
        self.evidence['spill_settings'] = settings

    def restart_worker(self, subscription, _slot):
        self.supervisor_log = self.supervisor_log_path(subscription)
        try:
            if self.configured:
                self.check_config_refused(
                    'administrator cannot edit streaming configuration while running',
                    f'SET SESSION AUTHORIZATION stream_operator; '
                    f'SELECT lake_replication.configure_native_streaming({subscription},false)', '55000')
            if self.drop:
                self.abandon_capture(subscription)
            else:
                self.crash_and_replay(subscription)
        finally:
            self.read_supervisor_log()

    def read_supervisor_log(self):
        log = self.command(self.container + ['cat', self.supervisor_log], required=False).stdout
        (self.output / 'managed-stream-supervisor.log').write_text(log)
        return log

    def wait_until(self, label, observe, ready, timeout=60):
        deadline = time.monotonic() + timeout
        latest = None
        while time.monotonic() < deadline:
            latest = observe()
            if ready(latest):
                return latest
            time.sleep(.2)
        raise AssertionError(f'{label} timed out. Last observation: {latest!r}')

    def worker(self, subscription, generation):
        query = f"""
            SELECT json_build_object('generation',c.config_generation,
                                     'supervisor',s.supervisor_pid,'child',s.native_sample_pid,
                                     'sender',r.active_pid)
            FROM lake_replication.worker_launch_config c
            JOIN lake_replication.service_status s USING(subscription_id)
            CROSS JOIN pg_replication_slots r
            WHERE c.subscription_id={subscription} AND r.slot_name='managed_native'
              AND c.config_generation={generation} AND s.native_sample_generation=c.config_generation
              AND s.state='running' AND s.supervisor_pid IS NOT NULL AND s.native_sample_pid IS NOT NULL AND r.active
        """
        return self.wait_until(f'active direct child for generation {generation}',
                               lambda: json.loads(self.value(query) or 'null'), bool)

    def ledger(self):
        script = '''
import fcntl
import json
import os
from pathlib import Path
import sys

root = Path(sys.argv[1])
directory = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
try:
    # Share the worker's ledger lock so growth cannot rename a scanned claim.
    fcntl.flock(directory, fcntl.LOCK_SH)
    entries = tuple(root.iterdir())
    print(json.dumps({
        'owners': sorted(entry.name for entry in entries if entry.name.startswith('owner-')),
        'claims': {
            entry.name: {payload.name: payload.stat().st_size for payload in entry.iterdir()}
            for entry in entries if entry.name.startswith('spill-')
        },
    }))
finally:
    os.close(directory)
'''
        result = self.command(self.container + ['python3', '-c', script, self.spill_root + '/data'])
        return json.loads(result.stdout)

    def wait_ledger(self, phase, owner, xid, *, retired=None):
        prefix = 'spill-' + owner.removeprefix('owner-') + f'-{xid}-'
        retired_prefix = 'spill-' + retired.removeprefix('owner-') + '-' if retired else None

        def ready(ledger):
            matching = [(name, files) for name, files in ledger['claims'].items() if name.startswith(prefix)]
            return (owner in ledger['owners'] and retired not in ledger['owners']
                    and not any(name.startswith(retired_prefix) for name in ledger['claims'] if retired_prefix)
                    and len(matching) == 1
                    and int(matching[0][0].rsplit('-', 2)[1]) > self.spill_step
                    and any(size > self.spill_step for size in matching[0][1].values()))

        ledger = self.wait_until(phase, self.ledger, ready)
        self.evidence.setdefault('spill_ledgers', {})[phase] = ledger
        self.check(phase, ready(ledger), True)
        return ledger

    def owner(self, subscription, generation):
        return self.value(f"""
            SELECT 'owner-' || system_identifier || '-' || database_oid || '-' || subscription_id || '-' ||
                   replace(stream_id::text,'-','') || '-' || generation
            FROM lake_replication.native_spill_generations
            WHERE subscription_id={subscription} AND generation={generation}
        """)

    def kill_worker(self, scope, worker):
        script = r'''
import os
from pathlib import Path
import signal
import sys

pid, supervisor, generation, scope, target = sys.argv[1:]
process = Path('/proc') / pid
binary = Path(os.readlink(process / 'exe')).name
parent = (process / 'stat').read_text().rsplit(')', 1)[1].split()[1]
environment = (process / 'environ').read_bytes().split(b'\x00')
expected = (f'LAKE_DIRECT_CONTROL_SCHEMA={scope}', f'LAKE_CONFIG_GENERATION={generation}')
if binary != 'lake-replication-direct' or parent != supervisor or not all(
    field.encode() in environment for field in expected
):
    raise SystemExit('sampled process is not the expected direct child of the managed supervisor')
if target == 'supervisor':
    if Path(os.readlink(Path('/proc') / supervisor / 'exe')).name != 'lake-replication-supervisor':
        raise SystemExit('unexpected supervisor binary')
    pid = supervisor
os.kill(int(pid), signal.SIGKILL)
'''
        self.command(self.container + ['python3', '-c', script, str(worker['child']),
                                       str(worker['supervisor']), str(worker['generation']), scope,
                                       self.evidence['kill_target']])

    def check_started(self, phase, worker, replay):
        pattern = re.compile(rf'^direct_started pid={worker["child"]} streaming=1 replay_lsn={re.escape(replay)}$', re.M)
        line = self.wait_until(phase, lambda: pattern.search(self.read_supervisor_log()), bool)
        self.evidence.setdefault('stream_dispatch', {})[phase] = dict(worker, log_line=line[0])
        self.check(phase, bool(line), True)

    def abandon_capture(self, subscription):
        scope = f'lake_direct_{subscription}'
        generation = int(self.value(f'''SELECT config_generation FROM lake_replication.worker_launch_config
                                      WHERE subscription_id={subscription}'''))
        worker = self.worker(subscription, generation)
        self.wait_feedback(subscription)
        self.check_started('launcher dispatches streaming capture', worker, self.start_floor)
        owner = self.owner(subscription, generation)
        self.abandoned_owner = owner
        self.drop_generation = generation
        self.drop_starts = self.supervisor_starts(subscription)

        with closing(Session(self.sql_args())) as writer:
            xid, = writer.query('BEGIN; SELECT pg_current_xact_id()::xid::text')
            writer.query('''INSERT INTO native_source
                SELECT i,repeat(md5(i::text),32) FROM generate_series(1000,3047) i''')
            self.wait_ledger('capture grows a claim for the open transaction', owner, xid)
            with closing(Session(self.sql_args())) as dispatch:
                # Block launcher scans and hold the service fence until DISABLE commits.
                dispatch.query(f'''
                    BEGIN;
                    SET LOCAL lock_timeout='5s';
                    SET LOCAL statement_timeout='15s';
                    LOCK TABLE lake_replication.subscriptions IN SHARE MODE;
                    SELECT subscription_id FROM lake_replication.service_status
                    WHERE subscription_id={subscription} FOR UPDATE
                ''')
                self.kill_worker(scope, worker)
                dispatch.query('ALTER SUBSCRIPTION managed_native DISABLE; COMMIT')
            self.wait("SELECT NOT active FROM pg_replication_slots WHERE slot_name='managed_native'", 't')
            writer.query('ROLLBACK')

        self.check('capture stays disabled at the abandoned generation', self.value(f'''
            SELECT desired_state='stopped' AND config_generation={generation}
            FROM lake_replication.worker_launch_config WHERE subscription_id={subscription}
        '''), 't')
        self.abandoned_ledger = self.wait_ledger('the grown claim survives the capture SIGKILL', owner, xid)
        self.abandoned_claim, = self.abandoned_ledger['claims']

    @contextmanager
    def hold_claim(self, claim):
        path = posixpath.join(self.spill_root, 'data', claim)
        script = '''
import fcntl
import os
import sys

directory = os.open(sys.argv[1], os.O_RDONLY | os.O_DIRECTORY)
fcntl.flock(directory, fcntl.LOCK_EX | fcntl.LOCK_NB)
print('locked', flush=True)
sys.stdin.buffer.read()
'''
        args = self.container + ['python3', '-c', script, path]
        with subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as process:
            try:
                readable, _, _ = select.select([process.stdout], [], [], 15)
                if not readable or process.stdout.readline().strip() != 'locked':
                    raise RuntimeError('could not lock the abandoned spill claim')
                yield
            finally:
                process.stdin.close()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=10)
            if process.returncode != 0:
                raise RuntimeError('abandoned spill claim lock holder exited unsuccessfully')

    def drop_and_verify(self, subscription):
        if not self.drop:
            return super().drop_and_verify(subscription)

        settings = json.dumps(self.evidence['spill_settings'])
        generation_row = f'''FROM lake_replication.native_spill_generations
            WHERE subscription_id={subscription} AND generation={self.drop_generation}'''
        with closing(Session(self.sql_args())) as blocker:
            blocker.query(f'''
                BEGIN;
                SET LOCAL lock_timeout='5s';
                SELECT subscription_id FROM lake_replication.native_registration
                WHERE subscription_id={subscription} FOR NO KEY UPDATE
            ''')
            aborted = self.sql("SET lock_timeout='1s';\nDROP SUBSCRIPTION managed_native", required=False)
            self.check('drop rolls back when it cannot lock the native slot binding',
                       aborted.returncode != 0 and '55P03' in aborted.stderr and 'drop_native_slot' in aborted.stderr,
                       True)
            blocker.query('ROLLBACK')
        self.check('failed drop preserves the stopped generation and source slot', self.value(f'''
            SELECT c.desired_state='stopped' AND c.config_generation={self.drop_generation}
               AND EXISTS (SELECT FROM pg_replication_slots r WHERE r.slot_name=n.slot_name AND NOT r.active)
            FROM lake_replication.worker_launch_config c
            JOIN lake_replication.native_registration n USING(subscription_id)
            WHERE c.subscription_id={subscription}
        '''), 't')
        self.check('failed drop preserves the spill binding without queuing cleanup', self.value(f'''
            SELECT obsolete AND NOT cleanup_pending AND cleanup_attempt_at IS NULL
                AND spill_settings='{settings}'::jsonb {generation_row}
        '''), 't')
        self.check('failed drop preserves the abandoned claim and payload', self.ledger(), self.abandoned_ledger)

        with self.hold_claim(self.abandoned_claim):
            super().drop_and_verify(subscription)
            attempt = self.wait_until('launcher attempts cleanup with the claim flock held', lambda: self.value(f'''
                SELECT cleanup_attempt_at FROM lake_replication.native_spill_generations
                WHERE subscription_id={subscription} AND generation={self.drop_generation}
                    AND obsolete AND cleanup_pending AND spill_settings='{settings}'::jsonb
            '''), bool)
            self.evidence['blocked_cleanup_attempt_at'] = attempt
            self.check('the attempted cleanup preserves the flocked claim and binding', self.ledger(),
                       self.abandoned_ledger)

        ledger = self.wait_until('launcher removes the abandoned claim and owner', self.ledger,
                                 lambda state: not state['owners'] and not state['claims'])
        self.evidence['spill_ledgers']['after drop cleanup'] = ledger
        self.check('drop cleanup removes the abandoned owner and grown claim', ledger, {'owners': [], 'claims': {}})
        cleared = self.wait(f'''
            SELECT count(*) FILTER (WHERE generation={self.drop_generation})=1
                AND bool_and(obsolete AND spill_settings IS NULL AND NOT cleanup_pending AND cleanup_attempt_at IS NULL)
            FROM lake_replication.native_spill_generations WHERE subscription_id={subscription}
        ''', 't')
        self.check('cleanup clears all path bindings and retains the exact obsolete owner identity',
                   (cleared, self.owner(subscription, self.drop_generation)), ('t', self.abandoned_owner))
        self.check('cleanup succeeds without a successor supervisor', self.supervisor_starts(subscription),
                   self.drop_starts)

    def crash_and_replay(self, subscription):
        scope = f'lake_direct_{subscription}'
        config = f'FROM lake_replication.worker_launch_config WHERE subscription_id={subscription}'
        generation = int(self.value('SELECT config_generation ' + config))
        worker = self.worker(subscription, generation)
        self.wait_feedback(subscription)
        before = self.progress(scope, 'before open transaction')
        self.check_started('launcher dispatches streaming capture', worker, self.start_floor)
        owner = self.owner(subscription, generation)
        starts = self.supervisor_starts(subscription)

        with closing(Session(self.sql_args())) as writer:
            xid, = writer.query('BEGIN; SELECT pg_current_xact_id()::xid::text')
            writer.query("""INSERT INTO native_source
                SELECT i,repeat(md5(i::text),32) FROM generate_series(1000,3047) i""")
            self.wait_ledger('original generation grows the open transaction spill beyond its first step', owner, xid)
            self.sql("INSERT INTO native_source VALUES (4000,'short commit before SIGKILL')")
            self.wait("SELECT note FROM native_mirror.native_source WHERE id=4000", 'short commit before SIGKILL')
            held = self.progress(scope, 'short receipt before SIGKILL')
            self.check('the later receipt advances once while the open transaction pins feedback',
                       (held['commits'] - before['commits'], held['publications'] - before['publications'],
                        held['published'] != before['published'], held['replay'], held['feedback']),
                       (1, 1, True, before['published'], before['published']))

            self.sql("INSERT INTO a VALUES (99,'journal while the direct replay floor is pinned')")
            self.wait('SELECT count(*) FROM iceberg_mirror.a WHERE id=99', '1')
            self.equal()
            self.check('open spilled rows stay invisible before SIGKILL', self.value(
                'SELECT count(*) FROM native_mirror.native_source WHERE id BETWEEN 1000 AND 3047'), '0')

            self.kill_worker(scope, worker)
            successor_generation = generation + 1
            self.wait(f'SELECT config_generation={successor_generation} ' + config, 't')
            successor = self.worker(subscription, successor_generation)
            self.check('SIGKILL automatically replaces the supervisor, capture child and sender',
                       all(successor[key] != worker[key] for key in ('supervisor', 'child', 'sender')), True)
            self.check('launcher starts the successor supervisor', self.supervisor_starts(subscription),
                       starts + (2 if self.kill_supervisor else 1))
            self.check_started('successor starts decoding from the durable replay floor', successor, held['replay'])
            self.check('the predecessor is obsolete and the successor remains current', self.value(f"""
                SELECT g.obsolete AND NOT s.obsolete AND g.stream_id=s.stream_id
                FROM lake_replication.native_spill_generations g
                JOIN lake_replication.native_spill_generations s USING(subscription_id)
                WHERE g.subscription_id={subscription} AND g.generation={generation}
                  AND s.generation={successor_generation}
            """), 't')
            self.wait_ledger('successor grows the replayed claim and removes the old owner and files',
                             self.owner(subscription, successor_generation), xid, retired=owner)
            replayed = self.progress(scope, 'after successor re-spills the open transaction')
            self.check('recovery preserves the durable short receipt and pinned feedback', replayed, held)
            self.check('only the short commit is visible after replay of the open transaction', self.value("""
                SELECT count(*)=1 AND min(id)=4000 FROM native_mirror.native_source WHERE id>=1000
            """), 't')
            writer.query("INSERT INTO native_source VALUES (3048,'suffix written to original XID after SIGKILL'); COMMIT")

        self.native_equal()
        self.wait_feedback(subscription)
        final = self.progress(scope, 'after the original transaction commits')
        self.check('each source commit publishes once and the long transaction uses multiple chunks',
                   (final['commits'] - before['commits'], final['publications'] - before['publications'],
                    final['chunks'] > 1, final['published'] != held['published']), (2, 2, True, True))
        self.check('the closed transaction releases the replay floor for feedback',
                   (final['replay'], final['feedback']), (final['published'], final['published']))
        self.check('mirror contains exactly the original prefix, suffix and short commit', self.value(
            'SELECT count(*) FROM native_mirror.native_source WHERE id>=1000'), '2050')
        final_ledger = self.wait_until('committed spill cleanup', self.ledger, lambda state: not state['claims'])
        self.evidence['spill_ledgers']['after commit'] = final_ledger
        self.check('neither generation retains a spill claim after convergence', final_ledger['claims'], {})
        self.check('native streaming does not stage rows in either journal', self.value(f"""
            SELECT NOT EXISTS (SELECT FROM lake_replication.transactions WHERE subscription_id={subscription})
               AND NOT EXISTS (SELECT FROM lake_replication.streamed_transactions WHERE subscription_id={subscription})
        """), 't')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--kill-supervisor', action='store_true',
                      help='terminate the disposable Rust supervisor instead of the direct child')
    mode.add_argument('--drop', action='store_true', help='drop the subscription after abandoning its spill claim')
    parser.add_argument('--configured', action='store_true', help='provision streaming through the installed SQL interface')
    parser.add_argument('--trusted-install', action='store_true', help='exercise configured drop with split ownership')
    options = parser.parse_args()
    sys.exit(ManagedStreamCrash(kill_supervisor=options.kill_supervisor, drop=options.drop,
                                configured=options.configured, trusted_install=options.trusted_install).run())
