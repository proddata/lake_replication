#!/usr/bin/env python3
"""Observe snapshot commit policy and reconcile an initializer exit after COMMIT.

Run with the same private images as wal_direct_snapshot.py. Each role default
gets a fresh Compose project, persistent slot and result directory.
"""
import json
import sys

from wal_direct_snapshot import SnapshotProbe


class BootstrapContract(SnapshotProbe):
    def __init__(self, default, expected):
        super().__init__()
        self.default = default
        self.expected = expected
        self.evidence.update(scope=__doc__, role_default=default, expected_commit=expected,
                             unqualified=['power loss', 'synchronous standby operation',
                                          'network failure during COMMIT', 'managed lifecycle'])

    def prepare_observer(self):
        # The existing bootstrap prototype uses a superuser in a disposable database.
        # Mapping rows follow the actual Iceberg inserts. The deferred trigger also
        # observes the setting after bootstrap() returns, during transaction commit.
        self.sql(f"""
            CREATE ROLE bootstrap_worker LOGIN SUPERUSER;
            ALTER ROLE bootstrap_worker SET synchronous_commit = '{self.default}';
            CREATE TABLE lake_direct.commit_observations (
                phase text, actor name, setting text, transaction_id xid8
            );
            CREATE FUNCTION lake_direct.observe_commit() RETURNS trigger
            LANGUAGE plpgsql AS $$ BEGIN
                INSERT INTO lake_direct.commit_observations VALUES
                    (TG_TABLE_NAME, session_user, current_setting('synchronous_commit'),
                     pg_current_xact_id());
                RETURN NULL;
            END $$;
            CREATE TRIGGER observe_copy AFTER INSERT ON lake_direct.mapping
                FOR EACH ROW EXECUTE FUNCTION lake_direct.observe_commit();
            CREATE TRIGGER observe_activation AFTER INSERT ON lake_direct.stream
                FOR EACH ROW EXECUTE FUNCTION lake_direct.observe_commit();
            CREATE CONSTRAINT TRIGGER observe_commit AFTER INSERT ON lake_direct.snapshot_state
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
                EXECUTE FUNCTION lake_direct.observe_commit();
        """)
        args = self.sql_args()
        args[args.index('-U') + 1] = 'bootstrap_worker'
        observed = self.command(args, input='SHOW synchronous_commit').stdout.strip()
        self.check('new connection inherits the requested role policy', observed, self.default)

    def observations(self):
        return json.loads(self.value("""
            SELECT coalesce(json_agg(json_build_array(phase, actor, setting, transaction_id::text)
                                     ORDER BY phase, transaction_id::text), '[]')
            FROM lake_direct.commit_observations
        """))

    def exercise(self):
        self.prepare()
        self.prepare_observer()
        settings = dict(LAKE_DIRECT_USER='bootstrap_worker')
        failed = self.command(self.initializer(**settings, LAKE_DIRECT_EXIT_AFTER_SNAPSHOT_COMMIT='1'),
                              required=False, timeout=210)
        self.check('initializer exits at the requested post-commit fault',
                   failed.returncode != 0 and 'injected exit after snapshot COMMIT' in failed.stderr, True)
        observed = self.observations()
        self.evidence['observations'] = observed
        self.check('copy, activation and deferred trigger use the expected durability',
                   [row[:3] for row in observed],
                   [[phase, 'bootstrap_worker', self.expected]
                    for phase in ('mapping', 'mapping', 'snapshot_state', 'stream')])
        self.check('both copies and activation share one transaction', len({row[3] for row in observed}), 1)
        self.check('initial checkpoint matches the complete snapshot', self.value("""
            SELECT consistent_lsn = published_lsn AND commits = 0 AND publications = 0
                AND rows_copied = 2000 AND table_count = 2
            FROM lake_direct.snapshot_state CROSS JOIN lake_direct.stream
        """), 't')
        self.equal()
        checkpoint = self.state()
        feedback = self.feedback()
        self.evidence.update(checkpoint=checkpoint, feedback=feedback)
        self.check('slot confirmation stays within the snapshot boundary', self.value("""
            SELECT confirmed_flush_lsn <= published_lsn
            FROM lake_direct.stream JOIN pg_replication_slots USING (slot_name)
        """), 't')
        # Make an accidental second snapshot observable even if it copied both tables.
        self.sql("INSERT INTO b VALUES (3000, 'pending at reconciliation')")
        retry = self.command(self.initializer(**settings))
        self.check('retry recognizes the original activation',
                   f'direct_snapshot_already_ready lsn={checkpoint}' in retry.stderr, True)
        self.check('retry keeps the checkpoint', self.state(), checkpoint)
        self.check('retry preserves slot confirmation', self.feedback(), feedback)
        self.check('retry performs no copy or activation', self.observations(), observed)
        self.check('marker awaits WAL publication',
                   self.value('SELECT count(*) FROM iceberg_mirror.b WHERE id=3000'), '0')
        self.command(self.worker(**settings, LAKE_DIRECT_MAX_COMMITS='1'))
        self.equal()
        self.check('WAL resumes exactly once', self.value('SELECT commits FROM lake_direct.stream'), '1')
        self.assert_no_copy_store()
        self.sql("SELECT pg_drop_replication_slot('wal_direct_slot')")


if __name__ == '__main__':
    sys.exit(max(BootstrapContract(default, expected).run()
                 for default, expected in [('off', 'on'), ('remote_apply', 'remote_apply')]))
