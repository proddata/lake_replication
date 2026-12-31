#!/usr/bin/env python3
"""Exercise packaged monitoring, schema drift and journal permissions alongside managed CDC."""
from contextlib import closing
import hashlib
import sys

from managed_native import ManagedNative
from probe import ROOT
from session import Session

ACL = 'tests/security/journal_data_access.sql'


class Operations(ManagedNative):
    check_monitor = True

    def provenance(self):
        super().provenance()
        self.evidence['scope'] = __doc__
        self.evidence['files_sha256'][ACL] = hashlib.sha256((ROOT / ACL).read_bytes()).hexdigest()

    def setup(self):
        super().setup()
        self.command(self.sql_args() + ['-v', 'worker_login=local_worker'],
                     input=(self.output / 'sources' / ACL).read_text())
        self.check('two-subscription journal and staging permission checks passed', True, True)
        self.verify_credential_contention()
        denied = self.sql("BEGIN; SET LOCAL lock_timeout='5s'; DROP EXTENSION lake_replication CASCADE; ROLLBACK",
                          required=False)
        self.check('the journaled subscription alone prevents extension removal',
                   denied.returncode != 0 and '55000:' in denied.stderr and
                   'cannot drop extension lake_replication while replication state remains' in denied.stderr, True)

    def verify_credential_contention(self):
        subscription = int(self.value("""SELECT subscription_id FROM lake_replication.subscriptions
                                         WHERE subscription_name='local_iceberg'"""))
        args = self.sql_args()
        args[args.index('-U') + 1] = 'local_worker'
        with closing(Session(args)) as reader:
            self.check('assigned worker can hold a credential read',
                       reader.query(f'BEGIN; SELECT count(*) FROM lake_replication.source_credentials({subscription})'),
                       ['1'])
            for command in ('ALTER SUBSCRIPTION local_iceberg DISABLE', 'DROP SUBSCRIPTION local_iceberg'):
                result = self.sql("SET statement_timeout='3s'; " + command, required=False)
                self.check(command + ' refuses credential contention promptly',
                           result.returncode != 0 and '55P03:' in result.stderr and
                           'End any open credential-read transaction' in result.stderr, True)
            reader.query('ROLLBACK')
        self.check('denied administration preserves both running states', self.value(f"""
            SELECT l.desired_state='running' AND s.desired_state='running'
            FROM lake_replication.worker_launch_config l JOIN lake_replication.service_status s
            USING(subscription_id) WHERE subscription_id={subscription}"""), 't')

    def verify_source_contention(self):
        # Both paths share the same source identity. Observe two failed
        # supervisor polls on one connection while the row is unavailable.
        identity = """SELECT generation,supervisor_pid,active_pid FROM
            lake_replication.native_subscription_status n JOIN pg_replication_slots r USING(slot_name)
            WHERE subscription_name='managed_native' AND service_state='running' AND active"""
        before = self.value(identity)
        self.check('native controller and sender are live before contention', bool(before), True)
        self.sql("""BEGIN; SET LOCAL statement_timeout='4s';
            SELECT src.source_id FROM lake_replication.sources src
            JOIN lake_replication.subscriptions s USING(source_id)
            WHERE s.subscription_name='managed_native' FOR NO KEY UPDATE OF src;
            DO $wait$
            DECLARE started timestamptz := clock_timestamp();
                    first_poll timestamptz; observed timestamptz; controller integer;
            BEGIN
                LOOP
                    PERFORM pg_stat_clear_snapshot();
                    SELECT pid,query_start INTO controller,first_poll FROM pg_stat_activity
                    WHERE datname=current_database() AND state='idle' AND query_start>started
                      AND query LIKE 'SELECT desired_state FROM lake_replication.native_service_state(%';
                    EXIT WHEN FOUND;
                    PERFORM pg_sleep(0.005);
                END LOOP;
                LOOP
                    PERFORM pg_stat_clear_snapshot();
                    SELECT query_start INTO observed FROM pg_stat_activity
                    WHERE pid=controller AND state='idle' AND query_start>first_poll
                      AND query LIKE 'SELECT desired_state FROM lake_replication.native_service_state(%';
                    EXIT WHEN FOUND;
                    PERFORM pg_sleep(0.005);
                END LOOP;
            END $wait$;
            ROLLBACK""")
        self.wait("SELECT service_state='running' AND native_failure IS NULL AND slot_active "
                  "FROM lake_replication.native_subscription_status WHERE subscription_name='managed_native'", 't')
        self.check('source lock retry keeps native generation, supervisor and sender', self.value(identity), before)

    def stop_native(self):
        # This disposable source has one writer. Hold its cooperative fence
        # across drain and DISABLE, before the lifecycle fixture writes again.
        with closing(Session(self.sql_args())) as controller:
            controller.query("""SET statement_timeout='5s';
                SELECT pg_advisory_lock(0x4C534243,
                    ('native_source'::regclass::oid::bigint-2147483648)::integer)""")
            subscription = int(self.value("""SELECT subscription_id FROM lake_replication.subscriptions
                                             WHERE subscription_name='managed_native'"""))
            self.wait_feedback(subscription)
            boundary, = controller.query(f'SELECT published_lsn FROM lake_direct_{subscription}.stream')
            super().stop_native()
            columns = controller.query(f"""BEGIN;
                ALTER TABLE native_source ADD COLUMN detail text;
                SELECT nullable_append_columns FROM lake_replication.check_native_nullable_append(
                    {subscription},'{boundary}'::pg_lsn);
                ROLLBACK""")
            self.check('stopped drained source passes fenced nullable append check', columns, ['{detail}'])
            self.check('schema check preserves slot feedback', controller.query(
                "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='managed_native'"),
                [boundary])

    def spill_owner(self):
        subscription, generation = map(int, self.value("""
            SELECT subscription_id,generation FROM lake_replication.native_registration
            WHERE slot_name='managed_native' AND running""").split('|'))
        owner = f'lake_replication.native_spill_owner({subscription},{generation})'
        obsolete = f'lake_replication.native_spill_obsolete_owner({subscription},{generation})'
        stream = self.value(f"SET SESSION AUTHORIZATION native_worker; SELECT stream_id FROM {owner}")
        self.check('worker spill identity matches source, database and subscription', self.value(f"""
            SELECT system_identifier=(pg_control_system()).system_identifier
               AND database_oid=(SELECT oid FROM pg_database WHERE datname=current_database())
               AND stream_id='{stream}'::uuid AND NOT obsolete
            FROM lake_replication.native_spill_generations
            WHERE subscription_id={subscription} AND generation={generation}"""), 't')
        for name, statement in (
                ('unassigned login cannot claim the spill generation',
                 f'SET SESSION AUTHORIZATION local_worker; SELECT * FROM {owner}'),
                ('live generation cannot be reclaimed', f'SELECT * FROM {obsolete}')):
            result = self.sql(statement, required=False)
            self.check(name, result.returncode != 0 and '42501:' in result.stderr, True)
        return subscription, generation, stream

    def verify_obsolete(self, identity):
        subscription, generation, stream = identity
        result = self.sql(f"""SET SESSION AUTHORIZATION native_worker;
            SELECT * FROM lake_replication.native_spill_owner({subscription},{generation})""", required=False)
        self.check('worker cannot enroll an obsolete generation',
                   result.returncode != 0 and '42501:' in result.stderr, True)
        self.check('administrator can identify the exact obsolete stream', self.value(f"""
            SET ROLE lake_replication_admin;
            SELECT stream_id FROM lake_replication.native_spill_obsolete_owner({subscription},{generation})"""),
            stream)

    def drop_and_verify(self, subscription):
        resumed = self.spill_owner()
        self.check('resume preserves stream identity under a newer generation',
                   (resumed[0], resumed[1] > self.first_owner[1], resumed[2]),
                   (subscription, True, self.first_owner[2]))
        super().drop_and_verify(subscription)
        self.verify_obsolete(resumed)

    def stop_and_verify(self):
        self.wait("""SELECT service_state='running' AND slot_active
                     FROM lake_replication.native_subscription_status
                     WHERE subscription_name='managed_native'""", 't')
        self.verify_monitor('ok', 0)
        self.verify_source_contention()
        self.first_owner = self.spill_owner()
        super().stop_and_verify()
        self.verify_obsolete(self.first_owner)
        self.verify_monitor('critical', 2)
        self.check('ordinary native registration retains bounded bootstrap', self.value("""
            SELECT snapshot_mode='bounded' AND to_regprocedure(
                'lake_direct_' || subscription_id || '.keeper_page_size()') IS NULL
            FROM lake_replication.native_subscription_status WHERE subscription_name='managed_native'"""), 't')
        self.check('source schema preflight matches bounded worker subset', self.value("""
            SELECT cardinality(table_issues)=0 AND column_issues='{}'::jsonb
            FROM lake_replication.inspect_native_snapshot_schema('managed_native_pub')"""), 't')
        self.check('measure actual source snapshot input', self.value("""
            SELECT measured_rows=3 AND input_status='within_limits'
            FROM lake_replication.measure_native_snapshot('managed_native_pub')"""), 't')
        subscription = int(self.value("""SELECT subscription_id FROM lake_replication.subscriptions
                                         WHERE subscription_name='managed_native'"""))
        diagnostic = f'SELECT status FROM lake_replication.native_schema_status({subscription})'
        self.check('fresh mirror has no drift', self.value(diagnostic), 'unchanged')
        self.check('report nullable addition without authorizing it', self.sql(f"""
            BEGIN;
            ALTER TABLE native_source ADD COLUMN detail text;
            {diagnostic};
            ROLLBACK;""").stdout.strip(), 'nullable_append_candidate')
        self.check('report incompatible change', self.sql(f"""
            BEGIN;
            ALTER TABLE native_source RENAME COLUMN note TO detail;
            {diagnostic};
            ROLLBACK;""").stdout.strip(), 'drift')
        self.check('rollback restores frozen schema', self.value(diagnostic), 'unchanged')


if __name__ == '__main__':
    sys.exit(Operations().run())
