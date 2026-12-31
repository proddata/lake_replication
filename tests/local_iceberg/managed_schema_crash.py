#!/usr/bin/env python3
"""Recover installed native nullable appends and journaled CDC after crashes and restart."""
import argparse
from contextlib import closing
import json
from pathlib import Path
import sys
import tarfile
from tempfile import TemporaryDirectory
import time

from managed_grouped import FeedbackCrash
from managed_native import ManagedNative
from managed_stock_pg_lake import STOCK_OVERRIDE, StockInstall
from session import Session


class SchemaCrash(FeedbackCrash, ManagedNative):
    native_options = "lake_schema_evolution='additive',"
    check_monitor = True

    def provenance(self):
        super().provenance()
        with tarfile.open(self.archive) as bundle:
            revision, = [entry for entry in bundle.getmembers() if entry.name.endswith('/SOURCE_REVISION')]
            with bundle.extractfile(revision) as source:
                self.evidence['archive_source_revision'] = source.read().decode().strip()

    def crash_backend(self, writer, pid):
        self.command(self.compose + ['exec', '-T', '-u', 'postgres', 'postgres', 'kill', '-KILL', str(pid)])
        # An idle psql reads stdin before it can notice the broken connection.
        writer.process.stdin.write('SELECT 1;\n')
        writer.process.stdin.close()
        self.check('application connection lost after SIGKILL', writer.process.wait(timeout=30) != 0, True)
        marker = f'(PID {pid}) was terminated by signal 9: Killed'
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            logs = self.command(self.compose + ['logs', '--no-color', 'postgres']).stdout
            _, signal, recovery = logs.partition(marker)
            if signal and 'automatic recovery in progress' in recovery:
                break
            time.sleep(0.2)
        else:
            raise RuntimeError(f'PostgreSQL did not report crash recovery for backend {pid}')
        self.wait('SELECT NOT pg_is_in_recovery()', 't')
        self.check('original postmaster recovered from backend loss', self.value(
            "SELECT system_identifier || ':' || pg_postmaster_start_time() FROM pg_control_system()"),
            self.evidence['cluster_identity'])

    def recover_journal(self, phase, row_id):
        self.wait(f"SELECT note FROM iceberg_mirror.a WHERE id={row_id}", phase)
        self.wait("""SELECT slot.active AND slot.confirmed_flush_lsn = c.acknowledged_lsn
                   AND c.acknowledged_lsn = c.staged_lsn AND c.staged_lsn = c.published_lsn
            FROM lake_replication.checkpoints c
            JOIN lake_replication.subscriptions s USING (subscription_id)
            JOIN pg_replication_slots slot ON slot.slot_name=s.subscription_name
            WHERE s.subscription_name='local_iceberg'""", 't')
        self.equal()
        self.evidence.setdefault('journal_feedback', {})[phase] = self.value(
            "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='local_iceberg'")

    def drop_and_verify(self, subscription):
        self.evidence['scope'] = __doc__
        self.evidence['cluster_identity'] = self.value(
            "SELECT system_identifier || ':' || pg_postmaster_start_time() FROM pg_control_system()")
        self.evidence['server_version'] = self.value('SHOW server_version')
        self.evidence['extension_versions'] = json.loads(self.value(
            'SELECT jsonb_object_agg(extname,extversion) FROM pg_extension'))
        control = f'lake_direct_{subscription}'
        schema = f"""SELECT jsonb_build_object(
            'columns', (SELECT jsonb_agg(attname ORDER BY attrelid,attnum) FROM pg_attribute
                WHERE attnum>0 AND NOT attisdropped AND attrelid IN
                    ('native_source'::regclass,'native_mirror.native_source'::regclass)),
            'mapping', (SELECT descriptor FROM {control}.mapping),
            'history', (SELECT coalesce(jsonb_agg(descriptor),'[]') FROM {control}.descriptor_history),
            'metadata_location', (SELECT metadata_location FROM lake_iceberg.tables_internal
                WHERE table_name='native_mirror.native_source'::regclass),
            'status', (SELECT status FROM lake_replication.native_schema_status({subscription})))"""
        progress = f"""SELECT jsonb_build_object('receipt',published_lsn,'replay',replay_lsn,
            'feedback',confirmed_flush_lsn,'commits',commits,'publications',publications)
            FROM {control}.stream JOIN pg_replication_slots USING(slot_name)"""
        self.sql('CHECKPOINT')
        # Commit one more publication after the checkpoint so that the slot
        # may recover behind the durable receipt when PostgreSQL restarts.
        self.change_and_wait("INSERT INTO native_source VALUES (66,'published before crash')")
        self.wait_feedback(subscription)
        self.stop_native()
        baseline = json.loads(self.value(schema))
        stopped = json.loads(self.value(progress))
        self.evidence.update(baseline_schema=baseline, stopped_progress=stopped)

        def check_restart(phase, previous):
            current = json.loads(self.value(progress))
            self.evidence[phase + '_progress'] = current
            # Slot feedback can rewind to its last persisted value on crash.
            # All transactional state must survive exactly. Never accept a gap
            # in retained WAL or feedback past the previous acknowledgement.
            self.check(phase + ' preserves the paused transaction state',
                       current, dict(previous, feedback=current['feedback']))
            self.check(phase + ' retains WAL through the replay floor without advancing feedback',
                       self.value(f"""
                SELECT NOT active AND invalidation_reason IS NULL AND wal_status IN ('reserved','extended')
                    AND restart_lsn <= confirmed_flush_lsn
                    AND confirmed_flush_lsn <= '{previous["feedback"]}'::pg_lsn
                    AND confirmed_flush_lsn <= replay_lsn AND replay_lsn <= published_lsn
                FROM {control}.stream JOIN pg_replication_slots USING(slot_name)"""), 't')
            return current

        self.sql("""BEGIN;
            UPDATE native_source SET note='old schema update' WHERE id=1;
            INSERT INTO native_source VALUES (71,'old schema insert');
            INSERT INTO a VALUES (71,'journal keeps running');
            COMMIT""")
        self.recover_journal('journal keeps running', 71)

        with closing(Session(self.sql_args())) as writer:
            pid, = writer.query('SELECT pg_backend_pid()')
            xid, = writer.query("""BEGIN;
                SET LOCAL synchronous_commit='on';
                ALTER TABLE native_source ADD COLUMN lost_append text;
                INSERT INTO native_source VALUES (72,'aborted','aborted');
                SELECT pg_current_xact_id()""")
            after_ddl, = writer.query(schema)
            pending = json.loads(after_ddl)
            self.evidence.update(precommit_backend=int(pid), precommit_schema=pending)
            self.check('both schemas changed inside the uncommitted DDL', pending['columns'].count('lost_append'), 2)
            self.check('old descriptor was recorded inside the uncommitted DDL', pending['history'], [baseline['mapping']])
            self.check('uncommitted DDL leaves receipt, replay and feedback fixed', json.loads(self.value(progress)), stopped)
            self.crash_backend(writer, int(pid))
        self.check('crash aborted the open DDL transaction', self.value(f"SELECT pg_xact_status('{int(xid)}')"), 'aborted')
        self.check('source and mirror catalogs, metadata, mapping and history rolled back',
                   json.loads(self.value(schema)), baseline)
        rolled_back = check_restart('rollback', stopped)
        self.check('uncommitted source row disappeared', self.value('SELECT count(*) FROM native_source WHERE id=72'), '0')
        self.sql("INSERT INTO a VALUES (75,'after precommit crash')")
        self.recover_journal('after precommit crash', 75)

        with closing(Session(self.sql_args())) as writer:
            pid, = writer.query('SELECT pg_backend_pid()')
            xid, = writer.query("""BEGIN;
                SET LOCAL synchronous_commit='on';
                ALTER TABLE native_source ADD COLUMN detail text;
                INSERT INTO native_source VALUES (73,'new schema insert','at commit');
                SELECT pg_current_xact_id()""")
            writer.query('COMMIT')
            committed = json.loads(self.value(schema))
            self.evidence.update(postcommit_backend=int(pid), postcommit_schema=committed)
            self.check('committed DDL changes both catalogs', committed['columns'].count('detail'), 2)
            self.check('committed DDL binds a new descriptor', committed['mapping'] != baseline['mapping'], True)
            self.check('committed DDL records the old descriptor', committed['history'], [baseline['mapping']])
            self.check('committed DDL leaves receipt, replay and feedback fixed', json.loads(self.value(progress)), rolled_back)
            self.crash_backend(writer, int(pid))
        self.check('durable DDL transaction survived the crash', self.value(f"SELECT pg_xact_status('{int(xid)}')"), 'committed')
        self.check('both catalogs, metadata, current mapping and prior descriptor survived',
                   json.loads(self.value(schema)), committed)
        postcommit = check_restart('postcommit', rolled_back)
        self.sql("INSERT INTO a VALUES (76,'after postcommit crash')")
        self.recover_journal('after postcommit crash', 76)

        self.command(self.compose + ['restart', 'postgres'], timeout=90)
        self.wait('SELECT NOT pg_is_in_recovery()', 't')
        restarted = self.value(
            "SELECT system_identifier || ':' || pg_postmaster_start_time() FROM pg_control_system()")
        cluster, started = self.evidence['cluster_identity'].split(':', 1)
        restarted_cluster, restarted_at = restarted.split(':', 1)
        self.evidence['restarted_cluster_identity'] = restarted
        self.check('PostgreSQL restarts with the same cluster and a new postmaster',
                   (restarted_cluster, restarted_at != started), (cluster, True))
        self.check('restart preserves the committed schema and metadata', json.loads(self.value(schema)), committed)
        check_restart('postmaster_restart', postcommit)
        self.check('queued rows remain unpublished with the new schema visible', self.value('''
            SELECT count(detail)=0 AND count(*)>0 AND count(*) FILTER (WHERE id>=71)=0
            FROM native_mirror.native_source'''), 't')
        self.sql("""BEGIN;
            DELETE FROM native_source WHERE id=3;
            UPDATE native_source SET detail='after crash' WHERE id=73;
            INSERT INTO native_source VALUES (74,'after crash','after crash');
            INSERT INTO a VALUES (77,'after postmaster restart');
            COMMIT""")
        self.recover_journal('after postmaster restart', 77)
        self.change_and_wait('ALTER SUBSCRIPTION managed_native ENABLE')
        self.wait_feedback(subscription)
        recovered = json.loads(self.value(progress))
        self.evidence['recovered_progress'] = recovered
        self.check('three queued source commits published once', recovered['commits'], stopped['commits'] + 3)
        self.check('receipt, replay and feedback converge', recovered['receipt'] == recovered['replay'] == recovered['feedback'], True)
        self.check('replayed rows have exact pre-append and post-append values', json.loads(self.value('''
            SELECT jsonb_agg(jsonb_build_array(id,note,detail) ORDER BY id)
            FROM native_mirror.native_source WHERE id IN (1,3,71,72,73,74)''')),
            [[1, 'old schema update', None], [71, 'old schema insert', None],
             [73, 'new schema insert', 'after crash'], [74, 'after crash', 'after crash']])
        self.change_and_wait("UPDATE native_source SET detail='live after drain' WHERE id=71")
        self.wait_feedback(subscription)
        # PostgreSQL may persist the newest slot position before either
        # backend crash. Also force a gap at a deterministic worker boundary.
        def append_with_feedback_behind():
            before = json.loads(self.value(progress))
            self.sql('ALTER TABLE native_source ADD COLUMN replacement_detail integer')
            self.check('append preserves the unacknowledged receipt and older feedback',
                       json.loads(self.value(progress)), before)

        self.crash_before_feedback(subscription,
            "SELECT active_pid FROM pg_replication_slots WHERE slot_name='managed_native'",
            while_stopped=append_with_feedback_behind)
        self.change_and_wait("UPDATE native_source SET replacement_detail=11 WHERE id=102")
        self.wait_feedback(subscription)
        self.check('replacement updates exactly one committed row after the append', self.value(
            'SELECT count(*)=1 AND min(replacement_detail)=11 FROM native_mirror.native_source WHERE id=102'), 't')
        self.verify_monitor('ok', 0)
        super().drop_and_verify(subscription)


class StockSchemaCrash(StockInstall, SchemaCrash):
    check_monitor = False

    def __init__(self, override):
        super().__init__()
        self.configure_stock(override)

    def provenance(self):
        super().provenance()
        self.stock_provenance()

    def setup(self):
        super().setup()
        self.setup_monitor()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--stock', action='store_true', help='use a fresh stock pg_lake 3.6 database')
    if not parser.parse_args().stock:
        return SchemaCrash().run()
    with TemporaryDirectory(prefix='lake-stock-schema-crash-') as directory:
        override = Path(directory) / 'compose.json'
        override.write_text(json.dumps(STOCK_OVERRIDE))
        return StockSchemaCrash(override).run()


if __name__ == '__main__':
    sys.exit(main())
