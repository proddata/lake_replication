#!/usr/bin/env python3
"""Reject a mismatched stored timeline before publication or WAL feedback."""
import sys

from direct_slot_identity import SlotIdentity


class TimelineIdentity(SlotIdentity):
    def exercise(self):
        self.bootstrap()
        self.sql("INSERT INTO a VALUES (1,'baseline',NULL)")
        self.run_group(1)
        self.wait('SELECT confirmed_flush_lsn=published_lsn FROM pg_replication_slots '
                  'JOIN lake_direct.stream USING (slot_name)', 't')
        checkpoint, feedback, counts = self.state(), self.feedback(), self.counts()
        floor = self.value("SELECT coalesce(replay_lsn::text,'unset') FROM lake_direct.stream")
        timeline = int(self.value('SELECT timeline FROM lake_direct.stream'))
        self.sql("INSERT INTO b VALUES (2,'pending')")

        # Simulate a stale timeline binding without promoting or rebinding this stream.
        self.sql('UPDATE lake_direct.stream SET timeline=timeline+1')
        self.reject('timeline mismatch rejected', 'cannot resume')
        self.assert_unchanged(checkpoint, feedback, counts)
        self.check('replay floor unchanged', self.value(
            "SELECT coalesce(replay_lsn::text,'unset') FROM lake_direct.stream"), floor)
        self.check('worker did not rewrite timeline', self.value('SELECT timeline FROM lake_direct.stream'),
                   str(timeline+1))

        self.sql(f'UPDATE lake_direct.stream SET timeline={timeline}')
        self.run_group(1)
        self.check('pending transaction publishes once', self.counts(), (2, 2))
        self.wait('SELECT confirmed_flush_lsn=published_lsn FROM pg_replication_slots '
                  'JOIN lake_direct.stream USING (slot_name)', 't')


if __name__ == '__main__':
    sys.exit(TimelineIdentity().run())
