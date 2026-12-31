#!/usr/bin/env python3
"""Publish old and new streamed relation shapes while an earlier spill pins feedback."""
import argparse
from contextlib import closing
import json
from pathlib import Path
import posixpath
import re
import sys
import tarfile
from tempfile import TemporaryDirectory

from managed_runtime import verify_running_image
from managed_stream_crash import ManagedStreamCrash
from managed_stock_pg_lake import STOCK_OVERRIDE, StockInstall
from session import Session


class SchemaInterleaved(ManagedStreamCrash):
    def __init__(self, *, same_xid=False, interrupt=False):
        super().__init__(configured=True)
        self.same_xid = same_xid
        self.interrupt = interrupt

    def provenance(self):
        super().provenance()
        self.evidence['scope'] = __doc__
        self.evidence['same_xid'] = self.same_xid
        self.evidence['interrupt'] = self.interrupt
        with tarfile.open(self.archive) as bundle:
            revision, = [member for member in bundle.getmembers() if member.name.endswith('/SOURCE_REVISION')]
            with bundle.extractfile(revision) as source:
                self.evidence['archive_source_revision'] = source.read().decode().strip()

    def exercise(self):
        verify_running_image(self, self.evidence['images']['PUSH_PG_LAKE_IMAGE']['id'])
        self.step('install the fresh bundle', self.install)
        self.evidence['server_version'] = self.value('SELECT version()')
        self.evidence['pg_lake_version'] = self.value("SELECT extversion FROM pg_extension WHERE extname='pg_lake'")
        self.step('start an explicit journaled subscription', self.setup)
        self.sql("""
            CREATE TABLE native_source (id bigint PRIMARY KEY, note text);
            CREATE TABLE native_other (id bigint PRIMARY KEY, note text);
            INSERT INTO native_source VALUES (1,'snapshot');
            INSERT INTO native_other VALUES (1,'snapshot');
            CREATE PUBLICATION managed_native_pub FOR TABLE native_source,native_other;
            GRANT SELECT ON native_source,native_other TO local_source;
            CREATE ROLE native_worker LOGIN;
            GRANT SELECT ON native_source,native_other TO native_worker;
        """)
        credentials = '\n'.join(('LAKE_SOURCE_USER=local_source', 'LAKE_DESTINATION_USER=native_worker',
                                 'LAKE_SOURCE_TLS_MODE=disable', 'LAKE_DESTINATION_TLS_MODE=disable', ''))
        self.command(self.container + ['sh', '-ec', 'umask 077; cat > /tmp/managed-native.env'], input=credentials)
        self.sql("""
            CREATE SUBSCRIPTION managed_native CONNECTION
                'host=127.0.0.1 port=5432 dbname=capture user=local_source sslmode=disable'
                PUBLICATION managed_native_pub WITH
                (lake_target='iceberg', lake_schema_evolution='additive', lake_native_worker='native_worker',
                 lake_target_schema='native_mirror', lake_credential_file='/tmp/managed-native.env');
        """)
        subscription = int(self.value("""SELECT subscription_id FROM lake_replication.native_registration
            WHERE slot_name='managed_native'"""))
        self.native_equal()
        self.wait('SELECT count(*) FROM native_mirror.native_other', '1')
        self.wait_feedback(subscription)
        self.stop_native()
        self.wait_feedback(subscription)
        self.start_floor = json.loads(self.evidence['native_progress'])['replay_floor']
        self.configure(subscription)
        self.sql('ALTER SUBSCRIPTION managed_native ENABLE')
        try:
            if self.same_xid:
                self.step('stream writes on both sides of an append within one source XID',
                          lambda: self.append_within_stream(subscription))
            else:
                self.step('interleave two streamed descriptors around the append',
                          lambda: self.interleave(subscription))
        finally:
            self.read_supervisor_log()
        self.step('drop native and preserve exact mirror contents', lambda: self.drop_and_verify(subscription))
        self.other_equal()
        self.step('journaled subscription continues publishing', self.journal_continues)

    def configure(self, subscription):
        self.spill_root = posixpath.join(self.value('SHOW data_directory'), 'lake_replication_spill')
        self.supervisor_log = self.supervisor_log_path(subscription)
        options = dict(step_bytes=self.spill_step, extent_bytes=4 << 20, subscription_bytes=32 << 20,
                       filesystem_bytes=128 << 20, min_free_bytes=64 << 20)
        self.sql(f"""
            ALTER ROLE local_source IN DATABASE capture SET logical_decoding_work_mem='64kB';
            SELECT lake_replication.configure_native_streaming({subscription},true,'{json.dumps(options)}');
        """)
        scope = f'lake_direct_{subscription}'
        self.evidence['spill_settings'] = json.loads(self.value(f'SELECT {scope}.stream_settings()'))

    def other_equal(self):
        self.wait("""SELECT NOT EXISTS (
            (TABLE native_other EXCEPT ALL TABLE native_mirror.native_other)
            UNION ALL
            (TABLE native_mirror.native_other EXCEPT ALL TABLE native_other))""", 't')

    def begin_spill(self, writer, owner, label, changes):
        xid, = writer.query('BEGIN; SELECT pg_current_xact_id()::xid::text')
        writer.query(changes)
        self.wait_ledger(label, owner, xid)
        return xid

    def append_within_stream(self, subscription):
        scope = f'lake_direct_{subscription}'
        generation = int(self.value(f"""SELECT config_generation FROM lake_replication.worker_launch_config
            WHERE subscription_id={subscription}"""))
        active = self.worker(subscription, generation)
        self.check_started('supervisor dispatches the installed streaming worker', active, self.start_floor)
        owner = self.owner(subscription, generation)
        before = self.progress(scope, 'before the mixed-descriptor transaction')
        with closing(Session(self.sql_args())) as writer:
            xid = self.begin_spill(writer, owner, 'old shape spills before altering the same source table', """
                INSERT INTO native_source SELECT i,repeat(md5(i::text),32) FROM generate_series(1000,3047) i
            """)
            writer.query("""
                SET LOCAL lock_timeout='10s';
                ALTER TABLE native_source ADD COLUMN detail varchar(12);
                INSERT INTO native_source SELECT i,repeat(md5(i::text),32),'after DDL'
                FROM generate_series(4000,5023) i
            """)
            self.check('the append remains invisible in both catalogs before commit', self.value("""
                SELECT count(*) FROM pg_attribute WHERE attname='detail' AND NOT attisdropped
                AND attrelid IN ('native_source'::regclass,'native_mirror.native_source'::regclass)
            """), '0')
            pattern = re.compile(rf'^direct_spilled xid={xid} rows=(\d+) bytes=\d+$', re.M)

            def observed_suffix():
                log = self.read_supervisor_log()
                if 'frozen relation descriptor changed' in log:
                    return 'worker rejected the uncommitted descriptor'
                if any(int(rows) > 2048 for rows in pattern.findall(log)):
                    return 'post-append rows spilled'

            observed = self.wait_until('observe the post-append WAL before source commit', observed_suffix, bool)
            self.evidence['uncommitted_descriptor_result'] = observed
            self.check('an open mixed-descriptor XID preserves its receipt and feedback',
                       self.progress(scope, 'after streaming the uncommitted append'), before)
            writer.query('COMMIT')

        self.native_equal()
        self.wait_feedback(subscription)
        final = self.progress(scope, 'after the mixed-descriptor transaction commits')
        self.check('a mixed-descriptor commit publishes once in multiple chunks',
                   (final['commits'] - before['commits'], final['publications'] - before['publications'],
                    final['chunks'] > 1, final['replay'], final['feedback']),
                   (1, 1, True, final['published'], final['published']))
        self.check('the worker streams the new shape without waiting for source commit or failing',
                   observed, 'post-append rows spilled')
        self.check('same capture worker handles both shapes', self.worker(subscription, generation), active)
        ledger = self.wait_until('committed spill cleanup', self.ledger, lambda state: not state['claims'])
        self.evidence['spill_ledgers']['after mixed commit'] = ledger

    def check_interleaved_receipt(self, scope, phase, previous, floor):
        held = self.progress(scope, phase)
        self.check(phase + ' publishes exactly one multi-chunk commit',
                   (held['commits'] - previous['commits'], held['publications'] - previous['publications'],
                    held['chunks'] > 1), (1, 1, True))
        self.check(phase + ' retains the original replay floor and feedback',
                   (held['replay'], held['feedback']), (floor, floor))
        self.check(phase + ' advances publication beyond the prior receipt', self.value(
            f"SELECT '{held['published']}'::pg_lsn > '{previous['published']}'::pg_lsn"), 't')
        return held

    def restart_interleaved_capture(self, subscription, scope, active, owner, xid, held):
        self.kill_worker(scope, active)
        generation = active['generation'] + 1
        replacement = self.worker(subscription, generation)
        self.check('capture termination replaces the supervisor, capture child and sender',
                   all(replacement[key] != active[key] for key in ('supervisor', 'child', 'sender')), True)
        self.check_started('replacement decodes from the replay floor before both later receipts',
                           replacement, held['replay'])
        self.wait_ledger('replacement re-spills the original XID and retires the abandoned claim',
                         self.owner(subscription, generation), xid, retired=owner)
        self.check('recovery preserves the new descriptor receipt and pinned slot feedback',
                   self.progress(scope, 'after re-spilling the original XID'), held)
        self.native_equal()
        self.other_equal()
        return replacement

    def interleave(self, subscription):
        scope = f'lake_direct_{subscription}'
        generation = int(self.value(f"""SELECT config_generation FROM lake_replication.worker_launch_config
            WHERE subscription_id={subscription}"""))
        active = self.worker(subscription, generation)
        self.check_started('supervisor dispatches the installed streaming worker', active, self.start_floor)
        owner = self.owner(subscription, generation)
        before = self.progress(scope, 'before opening the first stream')

        with closing(Session(self.sql_args())) as first, closing(Session(self.sql_args())) as later:
            xid = self.begin_spill(first, owner, 'earlier XID spills and remains open', """
                INSERT INTO native_other SELECT i,repeat(md5(i::text),32) FROM generate_series(1000,3047) i
            """)
            self.begin_spill(later, owner, 'old descriptor spills in a second open XID', """
                INSERT INTO native_source SELECT i,repeat(md5(i::text),32) FROM generate_series(4000,6047) i
            """)
            later.query('COMMIT')
            self.wait('SELECT count(*) FROM native_mirror.native_source', '2049')
            old = self.check_interleaved_receipt(scope, 'old descriptor receipt', before, before['published'])
            self.sql('ALTER TABLE native_source ADD COLUMN detail varchar(12), ADD COLUMN amount numeric(18,4)')
            self.check('append while the earlier stream is open preserves both positions and counters',
                       self.progress(scope, 'after append'), old)
            self.check('old rows expose nulls in both appended fields', self.value("""
                SELECT count(*)=2049 AND count(detail)=0 AND count(amount)=0 FROM native_mirror.native_source
            """), 't')
            self.check('source and mirror match the updated mapping', self.value(f"""
                SELECT status FROM lake_replication.native_schema_status({subscription})
                WHERE source_oid='native_source'::regclass
            """), 'unchanged')
            self.check('descriptor history records the old ordered column list', self.value(f"""
                SELECT string_agg(entry->>'name', ',' ORDER BY ordinal)
                FROM {scope}.descriptor_history
                CROSS JOIN LATERAL jsonb_array_elements(descriptor->'columns') WITH ORDINALITY c(entry, ordinal)
                WHERE source_relation='native_source'::regclass
            """), 'id,note')

            self.begin_spill(later, owner, 'new descriptor spills while the earliest XID stays open', """
                INSERT INTO native_source
                SELECT i,repeat(md5(i::text),32),'new',i/10000.0 FROM generate_series(7000,9047) i;
                UPDATE native_source SET detail='updated',amount=-1.2500 WHERE id=4000
            """)
            self.check('neither open XID makes its inserts visible before commit', self.value("""
                SELECT (SELECT count(*) FROM native_mirror.native_source WHERE id>=7000)=0
                   AND (SELECT count(*) FROM native_mirror.native_other WHERE id>=1000)=0
            """), 't')
            later.query('COMMIT')
            self.native_equal()
            new = self.check_interleaved_receipt(scope, 'new descriptor receipt', old, before['published'])
            self.check('earlier spilled rows remain invisible after both later receipts', self.value("""
                SELECT count(*) FROM native_mirror.native_other WHERE id>=1000
            """), '0')
            if self.interrupt:
                active = self.restart_interleaved_capture(subscription, scope, active, owner, xid, new)
            first.query("INSERT INTO native_source VALUES (9500,'earliest XID suffix','first',0.1250); COMMIT")

        self.native_equal()
        self.other_equal()
        self.wait_feedback(subscription)
        final = self.progress(scope, 'after the earliest XID commits')
        self.check('each source commit publishes once and the earliest XID applies in multiple chunks',
                   (final['commits'] - before['commits'], final['publications'] - before['publications'],
                    final['chunks'] > 1), (3, 3, True))
        self.check('closing the earliest XID releases replay and slot feedback to the publication',
                   (final['replay'], final['feedback']), (final['published'], final['published']))
        self.check('the mirror has the old rows, the new fields, the update and the earlier XID suffix', self.value("""
            SELECT count(*)=4098 AND count(detail)=2050 AND count(amount)=2050
               AND count(*) FILTER (WHERE id=4000 AND detail='updated' AND amount=-1.2500)=1
               AND count(*) FILTER (WHERE id=9500 AND detail='first' AND amount=0.1250)=1
            FROM native_mirror.native_source
        """), 't')
        self.check('earlier XID mirrors all of its original rows', self.value(
            'SELECT count(*) FROM native_mirror.native_other'), '2049')
        self.check('the expected capture child publishes the earliest XID',
                   self.worker(subscription, active['generation']), active)
        ledger = self.wait_until('committed spill cleanup', self.ledger, lambda state: not state['claims'])
        self.evidence['spill_ledgers']['after all commits'] = ledger


class StockInterleaved(StockInstall, SchemaInterleaved):
    check_monitor = False

    def __init__(self, override, **options):
        super().__init__(**options)
        self.configure_stock(override)

    def provenance(self):
        super().provenance()
        self.stock_provenance()

    def setup(self):
        super().setup()
        self.setup_monitor()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--stock', action='store_true', help='use a fresh stock pg_lake 3.6 database')
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument('--same-xid', action='store_true', help='append after spilling writes in the same XID')
    modes.add_argument('--interrupt', action='store_true', help='kill capture after both later receipts')
    options = parser.parse_args()
    if not options.stock:
        sys.exit(SchemaInterleaved(same_xid=options.same_xid, interrupt=options.interrupt).run())
    with TemporaryDirectory(prefix='stock-interleaved-') as directory:
        override = Path(directory) / 'compose.json'
        override.write_text(json.dumps(STOCK_OVERRIDE))
        sys.exit(StockInterleaved(override, same_xid=options.same_xid, interrupt=options.interrupt).run())
