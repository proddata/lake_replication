#!/usr/bin/env python3
"""Reject incompatible logical slot and publication bindings before WAL feedback."""
import sys

from wal_direct_coalescing import CoalescingProbe


class SlotIdentity(CoalescingProbe):
    def exercise(self):
        self.bootstrap()
        self.sql("INSERT INTO a VALUES (1,'baseline',NULL)")
        self.run_group(1)
        self.wait('SELECT confirmed_flush_lsn=published_lsn FROM pg_replication_slots '
                  'JOIN lake_direct.stream USING (slot_name)', 't')
        checkpoint, feedback, counts = self.state(), self.feedback(), self.counts()
        self.sql("INSERT INTO b VALUES (2,'pending')")
        self.sql("SELECT pg_create_physical_replication_slot('wrong_slot',true)")
        foreign_state = """SELECT (to_jsonb(s) - 'safe_wal_size')::text
            FROM pg_replication_slots s WHERE slot_name='wrong_slot'"""
        before = self.value(foreign_state)
        self.sql("UPDATE lake_direct.stream SET slot_name='wrong_slot'")
        self.reject('physical slot rejected', 'cannot resume')
        self.check('wrong slot state unchanged', self.value(foreign_state), before)
        self.sql("UPDATE lake_direct.stream SET slot_name='wal_direct_slot'; "
                 "SELECT pg_drop_replication_slot('wrong_slot')")
        self.assert_unchanged(checkpoint, feedback, counts)

        self.sql('CREATE PUBLICATION wrong_publication FOR TABLE a; '
                 "UPDATE lake_direct.stream SET publication='wrong_publication'")
        self.reject('wrong publication mapping rejected', 'exact, unfiltered')
        self.assert_unchanged(checkpoint, feedback, counts)
        self.sql("UPDATE lake_direct.stream SET publication='wal_direct_pub'")
        self.sql('CREATE SCHEMA added_members; '
                 'ALTER PUBLICATION wal_direct_pub ADD TABLES IN SCHEMA added_members')
        self.reject('schema membership rejected with unchanged explicit mapping', 'exact, unfiltered')
        self.assert_unchanged(checkpoint, feedback, counts)
        self.sql('ALTER PUBLICATION wal_direct_pub DROP TABLES IN SCHEMA added_members')

        self.run_group(1)
        self.check('pending transaction publishes once', self.counts(), (2, 2))
        self.wait('SELECT confirmed_flush_lsn=published_lsn FROM pg_replication_slots '
                  'JOIN lake_direct.stream USING (slot_name)', 't')

    def reject(self, label, diagnostic):
        result = self.command(self.worker(), required=False, timeout=20)
        self.check(label, result.returncode != 0 and diagnostic in result.stderr, True)

    def assert_unchanged(self, checkpoint, feedback, counts):
        self.check('publication checkpoint unchanged', self.state(), checkpoint)
        self.check('source feedback unchanged', self.feedback(), feedback)
        self.check('publication counters unchanged', self.counts(), counts)
        self.check('pending row remains invisible', self.value('SELECT count(*) FROM iceberg_mirror.b'), '0')


if __name__ == '__main__':
    sys.exit(SlotIdentity().run())
