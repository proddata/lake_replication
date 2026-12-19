#!/usr/bin/env python3
"""Exercise controller drop against a provisioned native stream."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'local_iceberg'))
from direct_scoped import Scoped
from scoped import drop_stream


class DropCheck(Scoped):
    def exercise(self):
        self.sql('CREATE SCHEMA iceberg_mirror')
        self.setup_stream('a')
        self.setup_stream('b')
        self.sql("INSERT INTO a VALUES (1,'preserved'); INSERT INTO b VALUES (2,'independent')")
        for table in 'ab':
            self.scope, self.generation = 'lake_direct_' + table, 1
            self.command(self.worker())
        self.equal()
        running = drop_stream(self, 'lake_direct_a', 1, required=False)
        self.check('running drop denied',
                   running.returncode != 0 and 'drop requires the stopped generation' in running.stderr, True)
        self.check('stop A before drop', self.value('SELECT lake_direct_a.transition(1,false)'), '2')
        stale = self.sql("""SET SESSION AUTHORIZATION lake_direct_a_sink_1;
            SELECT lake_direct_a.publish('0/1','0/2','0/3','[]',1)""", required=False)
        self.check('stopped generation denied', stale.returncode != 0 and 'stopped or stale' in stale.stderr, True)
        stale_drop = drop_stream(self, 'lake_direct_a', 1, required=False)
        self.check('stale drop denied',
                   stale_drop.returncode != 0 and 'drop requires the stopped generation' in stale_drop.stderr, True)
        drop_stream(self, 'lake_direct_a', 2)
        self.check('A control schema removed', self.value("SELECT to_regnamespace('lake_direct_a') IS NULL"), 't')
        self.check('A slot removed', self.value("SELECT NOT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name='slot_a')"), 't')
        self.check('A releases its target claim', self.value(
            "SELECT count(*) FROM direct_fixture.claim WHERE target='iceberg_mirror.a'::regclass"), '0')
        self.check('B retains its target and slot claim', self.value(
            "SELECT count(*) FROM direct_fixture.claim WHERE scope='lake_direct_b' AND slot='slot_b'"), '1')
        self.sql("INSERT INTO b VALUES (3,'after drop')")
        self.scope, self.generation = 'lake_direct_b', 1
        self.command(self.worker())
        self.equal()
        self.journal_empty()


if __name__ == '__main__':
    sys.exit(DropCheck().run())
