#!/usr/bin/env python3
"""Terminate an ordinary direct publisher after apply and before commit."""
import sys

from direct_reconnect import Reconnect
from session import Session


class SinkLoss(Reconnect):
    def exercise(self):
        self.bootstrap()
        self.sql("INSERT INTO a VALUES(1,'baseline',NULL)")
        self.run_group(1)
        checkpoint = self.state()
        counts = self.counts()
        self.sql('''ALTER FUNCTION lake_direct.publish(pg_lsn,pg_lsn,pg_lsn,jsonb,bigint)
            RENAME TO publish_before_sink_loss;
            CREATE FUNCTION lake_direct.publish(pg_lsn,pg_lsn,pg_lsn,jsonb,bigint DEFAULT 1)
            RETURNS boolean LANGUAGE plpgsql AS $$
            DECLARE applied boolean;
            BEGIN
                applied := lake_direct.publish_before_sink_loss($1,$2,$3,$4,$5);
                PERFORM pg_advisory_xact_lock(1818321765,2);
                RETURN applied;
            END $$;''')
        self.sql("BEGIN; UPDATE a SET note='changed' WHERE id=1; "
                 "INSERT INTO b VALUES(1,'replay'); COMMIT;")

        barrier = Session(self.sql_args())
        try:
            barrier.query('SELECT pg_advisory_lock(1818321765,2)')
            process, log, path = self.background('sink-loss', 1, 0)
            try:
                # The lock is reached only after native apply and the progress update.
                blocked = '''SELECT pid FROM pg_locks WHERE locktype='advisory'
                    AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
                    AND classid=1818321765 AND objid=2 AND objsubid=2 AND NOT granted'''
                self.wait(f'SELECT count(*) FROM ({blocked}) AS publisher', '1', timeout=20)
                self.check('terminated blocked publication session', self.value(
                    f'SELECT pg_terminate_backend(pid,5000) FROM ({blocked}) AS publisher'), 't')
                self.wait_log(process, path, 'direct_reconnect attempt=1')
                self.check('checkpoint survives rollback', self.state(), checkpoint)
                self.check('counters survive rollback', self.counts(), counts)
                self.check('update rolled back', self.value('SELECT note FROM iceberg_mirror.a'), 'baseline')
                self.check('insert rolled back', self.value('SELECT count(*) FROM iceberg_mirror.b'), '0')
                self.check('failed batch remains unacknowledged', self.value(f"""SELECT
                    confirmed_flush_lsn <= '{checkpoint}'::pg_lsn FROM pg_replication_slots
                    WHERE slot_name='wal_direct_slot'"""), 't')
                barrier.query('SELECT pg_advisory_unlock(1818321765,2)')
                self.finish(process, log)
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait()
                log.close()
        finally:
            barrier.close()

        self.equal()
        self.check('same worker publishes original transaction once', self.counts(), (2, 2))
        self.wait('SELECT confirmed_flush_lsn=published_lsn FROM pg_replication_slots '
                  'JOIN lake_direct.stream USING (slot_name)', 't', timeout=10)
        self.check('feedback catches up to durable publication', self.feedback(), self.state())
        self.sql("SELECT pg_drop_replication_slot('wal_direct_slot')")


if __name__ == '__main__':
    sys.exit(SinkLoss().run())
