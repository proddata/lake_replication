#!/usr/bin/env python3
"""Run two ordinary direct streams with controller-driven stop and restart."""
from contextlib import ExitStack
import sys

from wal_direct import ROOT
from wal_direct_coalescing import CoalescingProbe

sys.path.insert(0, str(ROOT / 'tests/direct_management'))
from scoped import install_stream


class Scoped(CoalescingProbe):
    def worker(self, **settings):
        return super().worker(LAKE_DIRECT_CONTROL_SCHEMA=self.scope,
                              LAKE_DIRECT_USER=f'{self.scope}_sink_{self.generation}',
                              LAKE_DIRECT_SOURCE_USER=f'{self.scope}_source', **settings)

    def setup_stream(self, table):
        scope = 'lake_direct_' + table
        self.sql(f'''CREATE TABLE {table}(id bigint PRIMARY KEY,note text);
            CREATE TABLE iceberg_mirror.{table}(id bigint NOT NULL,note text) USING iceberg;
            CREATE PUBLICATION pub_{table} FOR TABLE {table};
            SELECT pg_create_logical_replication_slot('slot_{table}','pgoutput');''')
        install_stream(self, scope, table, 'iceberg_mirror.'+table, 'slot_'+table, 'pub_'+table)

    def exercise(self):
        self.sql('CREATE SCHEMA iceberg_mirror')
        for table in 'ab':
            self.setup_stream(table)
        for operation in ('SELECT published_lsn FROM lake_direct_b.stream',
                          "SELECT lake_direct_b.publish('0/1','0/2','0/3','[]',1)"):
            result = self.sql('SET SESSION AUTHORIZATION lake_direct_a_sink_1; '+operation, required=False)
            self.check('other stream denied '+operation, result.returncode != 0 and '42501' in result.stderr, True)
        with ExitStack() as cleanup:
            def launch(table, generation, budget):
                self.scope = 'lake_direct_'+table
                self.generation = generation
                process, log, _ = self.background(f'{table}-{generation}',budget,0)

                def close():
                    if process.poll() is None:
                        process.kill()
                        process.wait()
                    log.close()

                cleanup.callback(close)
                self.wait(f"SELECT active FROM pg_replication_slots WHERE slot_name='slot_{table}'",'t')
                return process, log

            a, _ = launch('a',1,2)
            b, b_log = launch('b',1,2)
            self.sql("BEGIN; INSERT INTO a VALUES(1,'before'); INSERT INTO b VALUES(1,'before'); COMMIT")
            for table in 'ab':
                self.wait(f'SELECT commits FROM lake_direct_{table}.stream','1')
            self.check('controller fences A',self.value('SELECT lake_direct_a.transition(1,false)'),'2')
            # Reap the exact slot sender before restart. The old worker may
            # reconnect, so close its admission by disabling its login first.
            self.sql('ALTER ROLE lake_direct_a_sink_1 NOLOGIN; ALTER ROLE lake_direct_a_source NOLOGIN')
            self.check('controller terminates A sender',self.value('''SELECT pg_terminate_backend(active_pid,5000)
                FROM pg_replication_slots WHERE slot_name='slot_a' '''),'t')
            self.check('old worker exited',a.wait(timeout=15) != 0,True)
            self.wait("SELECT active FROM pg_replication_slots WHERE slot_name='slot_a'",'f')
            self.sql("BEGIN; INSERT INTO a VALUES(2,'stopped'); INSERT INTO b VALUES(2,'unaffected'); COMMIT")
            self.finish(b,b_log)
            self.check('B advanced while A stopped',self.value('SELECT commits FROM lake_direct_b.stream'),'2')
            self.check('A retains its checkpoint',self.value('SELECT commits FROM lake_direct_a.stream'),'1')
            self.check('controller starts next A generation',self.value('SELECT lake_direct_a.transition(2,true)'),'3')
            self.sql('ALTER ROLE lake_direct_a_source LOGIN')
            # The backlog can finish before a polling connection observes the slot active.
            self.scope, self.generation = 'lake_direct_a', 3
            self.command(self.worker())
        self.equal()
        for table in 'ab':
            self.check(f'{table} two exact publications',self.value(
                f"SELECT commits=2 AND publications=2 FROM lake_direct_{table}.stream"),'t')
            self.wait(f'''SELECT confirmed_flush_lsn=published_lsn FROM lake_direct_{table}.stream
                JOIN pg_replication_slots USING(slot_name)''','t')
            self.sql(f"SELECT pg_drop_replication_slot('slot_{table}')")
        self.journal_empty()


if __name__ == '__main__':
    sys.exit(Scoped().run())
