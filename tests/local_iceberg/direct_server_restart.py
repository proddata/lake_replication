#!/usr/bin/env python3
"""Recover buffered WAL after repeated sender losses and postmaster crash recovery."""
import sys

from direct_reconnect import Reconnect


class ServerRestart(Reconnect):
    def exercise(self):
        self.bootstrap()
        self.sql("INSERT INTO a VALUES (1,'baseline',NULL)")
        self.run_group(1)
        checkpoint = self.state()
        self.sql("INSERT INTO a VALUES (2,'buffered',NULL)")
        process, log, path = self.background('server-restart', 2, 60000)
        active = "SELECT active_pid FROM pg_replication_slots WHERE slot_name='wal_direct_slot'"
        try:
            self.wait_log(process, path, 'direct_buffered')
            for attempt in range(1, 5):
                sender = int(self.value(active))
                self.check('sender disconnect', self.value(f'SELECT pg_terminate_backend({sender},5000)'), 't')
                self.wait_log(process, path, f'direct_reconnect attempt={attempt}')
                self.wait(f'SELECT coalesce(({active}) <> {sender},false)', 't', timeout=15)
            # Killing a backend forces the postmaster to terminate all sessions
            # and restart the database in the same disposable service.
            sender = int(self.value(active))
            self.command(self.compose + ['exec', '-T', '--user', 'postgres', 'postgres',
                                         'kill', '-KILL', str(sender)])
            self.wait_log(process, path, 'direct_reconnect attempt=5')
            self.wait(f'SELECT coalesce(({active}) <> {sender},false)', 't', timeout=30)
            self.check('checkpoint unchanged through crash recovery', self.state(), checkpoint)
            self.sql("INSERT INTO b VALUES (2,'after recovery')")
            self.finish(process, log)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
            log.close()
        self.check('original process published both transactions once', self.counts(), (3, 2))
        self.equal()
        self.wait('SELECT confirmed_flush_lsn=published_lsn FROM pg_replication_slots '
                  'JOIN lake_direct.stream USING (slot_name)', 't')
        self.journal_empty()


if __name__ == '__main__':
    sys.exit(ServerRestart().run())
