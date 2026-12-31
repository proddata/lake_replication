#!/usr/bin/env python3
"""Installed nullable append failure and retry with active native and journaled CDC."""
import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import sys
import time

from managed_native import ManagedNative
from managed_schema_contention import SchemaContention
from managed_stock_pg_lake import STOCK_OVERRIDE, StockInstall


class OutageChecks:
    def exercise(self):
        self.evidence['scope'] = __doc__
        self.evidence['unqualified'].extend(['external object cleanup', 'prolonged storage outages',
                                            'streamed migration replay'])
        self.step('install the fresh bundle', self.install)
        self.step('start an explicit journaled subscription', self.setup)
        self.sql("""
            CREATE ROLE schema_owner;
            CREATE TABLE native_source (id bigint PRIMARY KEY, note text);
            ALTER TABLE native_source OWNER TO schema_owner;
            INSERT INTO native_source VALUES (1,'snapshot'), (2,'delete later');
            CREATE PUBLICATION managed_native_pub FOR TABLE native_source;
            GRANT SELECT ON native_source TO local_source;
            CREATE ROLE native_worker LOGIN;
            GRANT SELECT ON native_source TO native_worker;
        """)
        credentials = '\n'.join(('LAKE_SOURCE_USER=local_source',
                                  'LAKE_DESTINATION_USER=native_worker',
                                  'LAKE_SOURCE_TLS_MODE=disable',
                                  'LAKE_DESTINATION_TLS_MODE=disable', ''))
        self.command(self.compose + ['exec', '-T', '-u', 'postgres', 'postgres', 'sh', '-ec',
                                    'umask 077; cat > /tmp/managed-native.env'], input=credentials)
        self.sql(f"""
            CREATE SUBSCRIPTION managed_native CONNECTION
              'host=127.0.0.1 port=5432 dbname=capture user=local_source sslmode=disable'
              PUBLICATION managed_native_pub
              WITH (lake_target='iceberg', {self.native_options}
                    lake_native_worker='native_worker',
                    lake_target_schema='native_mirror',
                    lake_credential_file='/tmp/managed-native.env');
        """)
        subscription = int(self.value("SELECT subscription_id FROM lake_replication.subscriptions "
                                      "WHERE subscription_name='managed_native'"))
        self.step('initial snapshot matches the heap', self.native_equal)
        self.wait("SELECT active FROM pg_replication_slots WHERE slot_name='managed_native'", 't')
        self.change_and_wait("UPDATE native_source SET note='before outage' WHERE id=1")
        self.wait_feedback(subscription)
        self.step('fail and retry the append with native CDC enabled',
                  lambda: self.storage_outage(subscription))
        self.step('drop native and preserve the mirror',
                  lambda: ManagedNative.drop_and_verify(self, subscription))
        self.step('journaled subscription continues publishing', self.journal_continues)

    def native_status(self, subscription):
        return f'FROM lake_replication.native_subscription_status WHERE subscription_id={subscription}'

    def progress(self, subscription, stage):
        result = json.loads(self.value(f"""
            SELECT jsonb_build_object('receipt',to_jsonb(stream),'feedback',slot.confirmed_flush_lsn,
                       'generation',generation,'failures',total_failures,'slot_active',slot_active,
                       'slot_health',slot_health,'safe',
                       slot.restart_lsn <= slot.confirmed_flush_lsn
                         AND slot.confirmed_flush_lsn <= stream.replay_lsn
                         AND stream.replay_lsn <= stream.published_lsn AND slot.invalidation_reason IS NULL
                         AND slot.wal_status IN ('reserved','extended'))
            FROM lake_direct_{subscription}.stream
            JOIN pg_replication_slots slot USING (slot_name)
            JOIN lake_replication.native_subscription_status status ON status.subscription_id={subscription}
        """))
        self.evidence.setdefault('native_positions', {})[stage] = result
        return result

    def schema_state(self, subscription):
        scope = f'lake_direct_{subscription}'
        return json.loads(self.value(f"""
            SELECT jsonb_build_object(
                'mapping', (SELECT to_jsonb(m) FROM {scope}.mapping m),
                'history', (SELECT jsonb_agg(descriptor ORDER BY descriptor) FROM {scope}.descriptor_history),
                'iceberg_metadata', (SELECT to_jsonb(t) FROM lake_iceberg.tables_internal t
                    WHERE table_name='native_mirror.native_source'::regclass),
                'columns', (SELECT jsonb_agg(jsonb_build_array(attrelid::regclass::text,attname)
                                            ORDER BY attrelid,attnum)
                    FROM pg_attribute WHERE attnum>0 AND NOT attisdropped
                    AND attrelid IN ('native_source'::regclass,'native_mirror.native_source'::regclass)))
        """))

    def journal_progress(self, stage):
        result = json.loads(self.value("""
            SELECT jsonb_build_object('received',s.received_lsn,'published',s.published_lsn,
                                      'feedback',p.confirmed_flush_lsn)
            FROM lake_replication.subscription_status s
            JOIN pg_replication_slots p ON p.slot_name=s.subscription_name
            WHERE s.subscription_name='local_iceberg'
        """))
        self.evidence.setdefault('journal_positions', {})[stage] = result
        return result

    def drained(self, subscription, stage, before):
        self.native_equal()
        self.wait_feedback(subscription)
        after = self.progress(subscription, stage)
        self.check(stage + ' accounts for one source commit and one publication',
                   [after['receipt'][key] - before['receipt'][key] for key in ('commits', 'publications')],
                   [1, 1])
        self.check(stage + ' keeps the generation and converges healthy slot feedback',
                   [after['generation'], after['slot_health'], after['slot_active'], after['safe'],
                    after['receipt']['published_lsn'], after['receipt']['replay_lsn']],
                   [before['generation'], 'ready', True, True, after['feedback'], after['feedback']])
        self.check(stage + ' advances the durable receipt', self.value(
            f"""SELECT '{after["feedback"]}'::pg_lsn > '{before["feedback"]}'::pg_lsn"""), 't')
        return after

    def storage_outage(self, subscription):
        before = self.progress(subscription, 'before outage')
        self.check('native slot is active with durable feedback before the outage',
                   [before['slot_active'], before['slot_health'], before['safe'],
                    before['receipt']['published_lsn'], before['receipt']['replay_lsn']],
                   [True, 'ready', True, before['feedback'], before['feedback']])
        schema = self.schema_state(subscription)
        journal = self.journal_progress('before outage')
        append = 'ALTER TABLE native_source ADD COLUMN detail text;'
        try:
            self.command(self.compose + ['stop', 'storage'], timeout=30)
            running = self.command(self.compose + ['ps', '--services', '--status', 'running']).stdout.splitlines()
            self.check('fixture object storage is offline', 'storage' in running, False)
            journal_edge = self.value("""SET statement_timeout='5s';
                INSERT INTO native_source VALUES (3,'during outage');
                BEGIN;
                INSERT INTO a VALUES (3,'journaled during outage');
                SELECT pg_current_wal_insert_lsn();
                COMMIT;
            """)
            self.evidence['journal_wal_before_commit'] = journal_edge
            self.check('heap DML commits while storage is offline', self.value("""
                SELECT (SELECT note FROM native_source WHERE id=3), (SELECT note FROM a WHERE id=3)
            """), 'during outage|journaled during outage')

            started = time.monotonic()
            failed = self.sql(f"""
                SET SESSION AUTHORIZATION schema_owner;
                SET statement_timeout='30s';
                BEGIN;
                INSERT INTO native_source VALUES (99,'should roll back');
                {append}
                COMMIT;
            """, required=False)
            self.evidence['outage_ddl'] = dict(returncode=failed.returncode, stderr=failed.stderr,
                                               seconds=time.monotonic() - started)
            self.check('source owner append fails on an Iceberg metadata write',
                       failed.returncode != 0 and '08006' in failed.stderr and
                       'HTTP PUT' in failed.stderr and '/lake-push/iceberg/' in failed.stderr, True)
            self.check('failed append rolls back its source transaction', self.value(
                'SELECT count(*) FROM native_source WHERE id=99'), '0')
            self.wait(f"SELECT total_failures>{before['failures']} " + self.native_status(subscription),
                      't', timeout=90)
            self.check('outage preserves catalogs, mapping, history and Iceberg metadata pointers',
                       self.schema_state(subscription), schema)
            down = self.progress(subscription, 'storage offline')
            self.check('native CDC records failure with the original receipt, feedback and healthy history',
                       [down['generation'], down['receipt'], down['feedback'], down['safe'], down['slot_health']],
                       [before['generation'], before['receipt'], before['feedback'], True, 'ready'])
            self.wait(f"""
                SELECT p.confirmed_flush_lsn > '{journal_edge}'::pg_lsn
                   AND p.confirmed_flush_lsn <= s.staged_lsn AND s.staged_transactions=1
                FROM lake_replication.subscription_status s
                JOIN pg_replication_slots p ON p.slot_name=s.subscription_name
                WHERE s.subscription_name='local_iceberg'
            """, 't')
            journal_down = self.journal_progress('storage offline')
            self.check('journal capture acknowledges durable ingestion without publishing through the outage',
                       journal_down['published'], journal['published'])
        finally:
            self.command(self.compose + ['start', 'storage'], timeout=30)

        recovered = self.drained(subscription, 'outage backlog drained', before)
        self.wait("SELECT note FROM iceberg_mirror.a WHERE id=3", 'journaled during outage')
        self.equal()
        self.sql(f"""
            SET SESSION AUTHORIZATION schema_owner;
            SET statement_timeout='30s';
            BEGIN;
            INSERT INTO native_source VALUES (4,'old shape in retry');
            {append}
            INSERT INTO native_source VALUES (5,'new shape in retry','new');
            UPDATE native_source SET detail='updated' WHERE id=1;
            DELETE FROM native_source WHERE id=2;
            COMMIT;
        """)
        self.drained(subscription, 'successful append drained', recovered)
        self.check('successful retry registers the exact old descriptor and updated mapping', self.value(f"""
            SELECT status, (SELECT jsonb_agg(descriptor->'columns'->i->>'name' ORDER BY i)
                            FROM lake_direct_{subscription}.descriptor_history,
                            LATERAL generate_series(0, jsonb_array_length(descriptor->'columns')-1) i)
            FROM lake_replication.native_schema_status({subscription})
        """), 'unchanged|["id", "note"]')
        rows = json.loads(self.value("""
            SELECT jsonb_agg(jsonb_build_array(id,note,detail) ORDER BY id)
            FROM native_mirror.native_source
        """))
        self.check('mirror contains exact committed values across descriptors and excludes rolled-back rows',
                   rows, [[1, 'before outage', 'updated'], [3, 'during outage', None],
                          [4, 'old shape in retry', None], [5, 'new shape in retry', 'new']])
        self.journal_progress('after recovery')
        self.verify_monitor('ok', 0)


class SchemaOutage(OutageChecks, SchemaContention):
    pass


class StockSchemaOutage(OutageChecks, StockInstall, ManagedNative):
    native_options = SchemaContention.native_options

    def __init__(self, override):
        super().__init__()
        self.configure_stock(override)
        self.evidence['unqualified'].remove('manifest cleanup and storage failure')
        self.evidence['unqualified'].append('manifest cleanup')

    def provenance(self):
        super().provenance()
        self.stock_provenance()

    def setup(self):
        super().setup()
        self.setup_monitor()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--stock', action='store_true', help='use a fresh stock pg_lake 3.6 database')
    if not parser.parse_args().stock:
        sys.exit(SchemaOutage().run())
    with TemporaryDirectory(prefix='lake-stock-outage-') as directory:
        override = Path(directory) / 'compose.json'
        override.write_text(json.dumps(STOCK_OVERRIDE))
        sys.exit(StockSchemaOutage(override).run())
