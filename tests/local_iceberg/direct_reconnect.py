#!/usr/bin/env python3
"""Exercise real WAL sender loss with the same ordinary direct worker process."""
import sys
import time

from wal_direct_coalescing import CoalescingProbe


class Reconnect(CoalescingProbe):
    def wait_log(self, process, path, marker):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if marker in path.read_text():
                return
            if process.poll() is not None:
                raise RuntimeError(path.read_text())
            time.sleep(.05)
        raise RuntimeError(f'missing worker event {marker}')

    def exercise(self):
        self.bootstrap()
        previous = self.state()
        self.sql("INSERT INTO a VALUES(1,'buffered',NULL)")
        process, log, path = self.background('buffered', 2, 60000)
        try:
            self.wait_log(process, path, 'direct_buffered')
            self.check('sender terminated', self.value('''SELECT pg_terminate_backend(active_pid,5000)
                FROM pg_replication_slots WHERE slot_name='wal_direct_slot' '''), 't')
            self.wait_log(process, path, 'direct_reconnect attempt=1')
            self.check('buffered checkpoint unchanged', self.state(), previous)
            self.sql("INSERT INTO b VALUES(1,'after reconnect')")
            self.finish(process, log)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
            log.close()
        self.check('replayed buffered transactions once', self.counts(), (2, 1))
        self.equal()
        # Terminate the real sender from inside publication. The sleep lets
        # the socket close before the successful SQL reply reaches the worker.
        self.sql('''ALTER FUNCTION lake_direct.publish(pg_lsn,pg_lsn,pg_lsn,jsonb,bigint)
            RENAME TO publish_before_disconnect;
            CREATE FUNCTION lake_direct.publish(pg_lsn,pg_lsn,pg_lsn,jsonb,bigint)
            RETURNS boolean LANGUAGE plpgsql AS $$
            DECLARE applied boolean;
            BEGIN
                applied := lake_direct.publish_before_disconnect($1,$2,$3,$4,$5);
                PERFORM pg_terminate_backend(active_pid,5000) FROM pg_replication_slots
                    WHERE slot_name='wal_direct_slot'
                      AND (SELECT commits FROM lake_direct.stream)=3;
                PERFORM pg_sleep(.2);
                RETURN applied;
            END $$;''')
        self.sql("INSERT INTO b VALUES(2,'durable before feedback')")
        process, log, path = self.background('durable', 2, 0)
        try:
            self.wait_log(process, path, 'direct_reconnect attempt=1')
            self.check('durable commit survived sender loss', self.counts(), (3, 2))
            self.sql("INSERT INTO a VALUES(2,'after durable reconnect',NULL)")
            self.finish(process, log)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
            log.close()
        self.check('reconnect preserves original commit budget', self.counts(), (4, 3))
        self.equal()
        self.check('feedback bounded by checkpoint', self.value('''SELECT confirmed_flush_lsn<=published_lsn
            FROM pg_replication_slots JOIN lake_direct.stream USING(slot_name)'''), 't')
        self.evidence['durable_after_sender_loss_log'] = path.read_text()
        self.journal_empty()
        self.sql("SELECT pg_drop_replication_slot('wal_direct_slot')")


if __name__ == '__main__':
    sys.exit(Reconnect().run())
