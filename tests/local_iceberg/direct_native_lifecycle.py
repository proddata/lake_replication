#!/usr/bin/env python3
"""Private generation fencing with actual Iceberg writes and WAL feedback."""
from contextlib import closing
import sys

from wal_direct import ROOT
from wal_direct_coalescing import CoalescingProbe
from session import Session


class Lifecycle(CoalescingProbe):
    def worker(self, **settings):
        return super().worker(LAKE_DIRECT_USER=self.sink, LAKE_DIRECT_SOURCE_USER='direct_source', **settings)

    def exercise(self):
        self.bootstrap()
        self.sql((ROOT / 'tests/direct_management/native.sql').read_text())
        self.sql((ROOT / 'tests/direct_management/worker_grants.sql').read_text())
        self.sink = 'direct_sink_1'
        with closing(Session(self.sql_args())) as publisher:
            publisher.query('BEGIN; SELECT id FROM lake_direct.stream FOR UPDATE')
            self.sql("INSERT INTO a VALUES(1,'first',NULL)")
            process, log, _ = self.background('publishing', 1, 0)
            try:
                self.wait("""SELECT count(*) FROM pg_stat_activity WHERE wait_event_type='Lock'
                    AND query LIKE 'BEGIN; SELECT lake_direct.publish(%'""", '1')
                with closing(Session(self.sql_args())) as stopper:
                    pid = stopper.query('SELECT pg_backend_pid()')[0]
                    stopper.process.stdin.write('SELECT lake_direct.transition(1,false);\n')
                    stopper.process.stdin.flush()
                    self.wait(f'SELECT cardinality(pg_blocking_pids({int(pid)}))', '1')
                    publisher.query('COMMIT')
                    self.finish(process, log)
                    self.check('stop completed after publication', stopper.query('SELECT 1'), ['2','1'])
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait()
                log.close()
        self.check('stop preserved committed progress', self.counts(), (1,1))
        self.equal()
        self.sql("INSERT INTO b VALUES(2,'after stop')")
        self.reject_generation('stopped')
        self.check('restart advances generation', self.value('SELECT lake_direct.transition(2,true)'), '3')
        self.reject_generation('stale')
        self.sink = 'direct_sink_3'
        self.verify_grants()
        self.run_group(1)
        self.check('new generation applies retained WAL once', self.counts(), (2,2))
        self.check('feedback caught up', self.feedback(), self.state())
        self.sql("SELECT pg_drop_replication_slot('wal_direct_slot')")

    def verify_grants(self):
        for statement in (
            "SELECT lake_direct.apply_payload('[]')",
            "SELECT lake_direct.publish_unmanaged('0/1','0/2','0/3','[]',1)",
            "UPDATE lake_direct.stream SET commits=0",
            "SELECT lake_direct.transition(3,false)",
            "SELECT * FROM lake_direct.worker_generation",
            "INSERT INTO iceberg_mirror.b VALUES(99,'forbidden')",
        ):
            result = self.sql('SET SESSION AUTHORIZATION direct_sink_3; '+statement, required=False)
            self.check('access denied: '+statement, result.returncode != 0 and
                       '42501' in result.stderr, True)
        result = self.sql("SET SESSION AUTHORIZATION direct_unbound; SET lake_direct.generation='3'; "
                          "SELECT lake_direct.publish('0/1','0/2','0/3','[]',1)", required=False)
        self.check('unbound login cannot forge generation', result.returncode != 0 and
                   'generation is stopped or stale' in result.stderr, True)

    def reject_generation(self, label):
        before = self.state()
        result = self.command(self.worker(), required=False)
        self.check(label+' generation rejected', result.returncode != 0 and
                   'generation is stopped or stale' in result.stderr, True)
        self.check(label+' checkpoint unchanged', self.state(), before)
        self.check(label+' feedback bounded', self.value('''SELECT confirmed_flush_lsn<=published_lsn
            FROM pg_replication_slots JOIN lake_direct.stream USING(slot_name)'''), 't')
        self.check(label+' mirror unchanged', self.value('SELECT count(*) FROM iceberg_mirror.b'), '0')


if __name__ == '__main__':
    sys.exit(Lifecycle().run())
