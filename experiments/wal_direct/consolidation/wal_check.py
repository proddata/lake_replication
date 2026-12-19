#!/usr/bin/env python3
"""Short WAL comparisons on fresh private native mirrors."""
import argparse
from pathlib import Path
import re
import sys
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[2] / 'tests/local_iceberg'))
from wal_direct_coalescing import CoalescingProbe


MODES = ('ordered', 'folded', 'grouped')


def workload(commits=32):
    # Same operation order and values as check.mixed_batch(), issued as heap DML.
    for low in range(5, 5 + commits * 4, 4):
        yield 'BEGIN;'
        for table in 'ab':
            yield (f"INSERT INTO {table} SELECT i,repeat('x',256) "
                   f"FROM generate_series({low},{low + 3}) i;")
        for table in 'ab':
            yield f"UPDATE {table} SET note=repeat('u',256) WHERE id={low - 4};"
            yield f'DELETE FROM {table} WHERE id={low - 3};'
        yield 'COMMIT;'


class WalComparison(CoalescingProbe):
    def __init__(self, mode, paced):
        super().__init__()
        self.mode = mode
        self.paced = paced
        self.evidence.update(scope=__doc__, mode=mode, paced=paced, unqualified=[
            'sustained throughput', 'concurrent writers', 'power loss', 'snapshot bootstrap'])

    def before_slot(self):
        """Optional fixture-only seed data shared by heap and mirror."""

    def bootstrap(self):
        self.sql((HERE.parent / 'install.sql').read_text())
        if self.mode != 'ordered':
            for script in ('fold.sql', 'publish.sql'):
                self.sql((HERE / script).read_text())
            self.sql(f"ALTER ROLE postgres SET lake_direct.fold_mode = '{self.mode}'")
            self.check('fresh session uses requested mode', self.value('SHOW lake_direct.fold_mode'), self.mode)
        self.sql('CREATE SCHEMA iceberg_mirror')
        # No concurrent writers. Seed both sides before creating the slot.
        for table in 'ab':
            target = 'iceberg_mirror.' + table
            self.sql(f"""CREATE TABLE {table}(id bigint PRIMARY KEY, note text);
                INSERT INTO {table} SELECT i,'seed' FROM generate_series(1,4) i;
                CREATE TABLE {target}(id bigint NOT NULL, note text) USING iceberg;
                INSERT INTO {target} SELECT * FROM {table};
                INSERT INTO lake_direct.mapping SELECT '{table}'::regclass,'{target}'::regclass,
                    lake_direct.descriptor('{table}'),lake_direct.shape('{table}'),lake_direct.shape('{target}');""")
        self.before_slot()
        self.sql('CREATE PUBLICATION wal_direct_pub FOR TABLE a,b')
        self.sql("SELECT pg_create_logical_replication_slot('wal_direct_slot','pgoutput')")
        self.sql("""INSERT INTO lake_direct.stream(id,slot_name,publication,system_identifier,
                database_oid,timeline,published_lsn)
            SELECT 1,slot_name,'wal_direct_pub',(pg_control_system()).system_identifier::text,
                (SELECT oid FROM pg_database WHERE datname=current_database()),
                (pg_control_checkpoint()).timeline_id,confirmed_flush_lsn
            FROM pg_replication_slots WHERE slot_name='wal_direct_slot'""")

    def files(self):
        return int(self.value("""SELECT count(*) FROM lake_table.files WHERE table_name IN
            ('iceberg_mirror.a'::regclass,'iceberg_mirror.b'::regclass)"""))

    def exercise(self):
        self.evidence['direct_binary_sha256'] = self.command(
            self.compose + ['exec', '-T', 'postgres', 'sha256sum', '/usr/local/bin/lake-replication-direct']
        ).stdout.split()[0]
        self.bootstrap()
        self.equal()
        self.evidence.update(files_before=self.files(), start_lsn=self.state())
        if self.paced:
            return self.paced_run()
        self.sql('\n'.join(workload()))
        start = time.monotonic()
        result = self.command(self.worker(LAKE_DIRECT_MAX_COMMITS='32', LAKE_DIRECT_PUBLISH_INTERVAL_MS='60000'))
        self.evidence['worker_wall_seconds'] = time.monotonic() - start
        (self.output / 'worker.log').write_text(result.stderr)
        self.evidence.update(files_after=self.files(), published_lsn=self.state(), feedback_lsn=self.feedback())
        self.check('one complete original WAL window', re.findall(
            r'^direct_published .*?transactions=([0-9]+) rows=([0-9]+) ', result.stderr, re.M), [('32', '384')])
        self.check('commits and publications', self.counts(), (32, 1))
        self.check('expected publication receipt format', self.value(
            "SELECT last_digest LIKE 'fold-v1:%' FROM lake_direct.stream"),
            'f' if self.mode == 'ordered' else 't')
        self.check('checkpoint advanced', self.state() != self.evidence['start_lsn'], True)
        self.check('feedback bounded by publication', self.value('''SELECT confirmed_flush_lsn<=published_lsn
            FROM pg_replication_slots JOIN lake_direct.stream USING(slot_name)'''), 't')
        self.equal()
        self.journal_empty()
        for table in 'ab':
            self.check('final row count ' + table, self.value(f'SELECT count(*) FROM iceberg_mirror.{table}'), '100')
        if self.mode == 'grouped':
            self.sql((HERE / 'retry.sql').read_text())
            self.check('receipt and retry SQL assertions completed', self.counts(), (32, 1))
            self.equal()
            self.check_recovery()
        self.sql("SELECT pg_drop_replication_slot('wal_direct_slot')")

    def paced_run(self):
        commands = [r'SELECT clock_timestamp() AS epoch \gset']
        n = 0
        for stmt in workload(128):
            commands.append(stmt)
            if stmt == 'COMMIT;':
                n += 1
                commands.append(f"SELECT {n},extract(epoch FROM clock_timestamp()-:'epoch'::timestamptz);")
                if n < 128:
                    commands.append(f"SELECT pg_sleep(greatest(0,{n}/8.0-extract(epoch FROM "
                                    "clock_timestamp()-:'epoch'::timestamptz)));")
        process, log, path = self.background('paced', 128, 60000)
        try:
            self.wait("SELECT active FROM pg_replication_slots WHERE slot_name='wal_direct_slot'", 't')
            start = time.monotonic()
            times = self.sql('\n'.join(commands)).stdout
            source_done = time.monotonic()
            self.finish(process, log)
            end = time.monotonic()
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
            log.close()
        (self.output / 'source-times.txt').write_text(times)
        self.evidence.update(source_seconds=source_done-start, drain_seconds=end-source_done,
                             files_after=self.files(), published_lsn=self.state(), feedback_lsn=self.feedback())
        self.check('four complete windows', re.findall(
            r'^direct_published .*?transactions=([0-9]+) rows=([0-9]+) ', path.read_text(), re.M),
            [('32', '384')] * 4)
        self.check('paced progress', self.counts(), (128, 4))
        self.check('feedback caught up', self.feedback(), self.state())
        self.equal()
        self.journal_empty()
        self.sql("SELECT pg_drop_replication_slot('wal_direct_slot')")

    def check_recovery(self):
        before = self.state()
        self.sql("BEGIN; INSERT INTO a VALUES(200,'initial'); UPDATE a SET note=NULL WHERE id=200; COMMIT;")
        failed = self.command(self.worker(LAKE_DIRECT_EXIT_BEFORE_FEEDBACK='1'), required=False)
        self.check('worker exits after durable publication', failed.returncode != 0 and
                   'injected exit after publication before feedback' in failed.stderr, True)
        self.check('grouped receipt committed', self.counts(), (33, 2))
        self.check('no feedback for ambiguous publication', self.value(
            f"SELECT confirmed_flush_lsn<='{before}'::pg_lsn FROM pg_replication_slots "
            "WHERE slot_name='wal_direct_slot'"), 't')
        self.equal()
        self.sql("INSERT INTO b VALUES(200,'restart')")
        self.run_group(1)
        self.check('restart skips the durable batch', self.counts(), (34, 3))
        self.check('restart feedback bounded by publication', self.value('''SELECT confirmed_flush_lsn<=published_lsn
            FROM pg_replication_slots JOIN lake_direct.stream USING(slot_name)'''), 't')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--modes', nargs='+', choices=MODES, default=MODES)
    parser.add_argument('--paced', action='store_true', help='128 commits targeting 8/s')
    args = parser.parse_args()
    sys.exit(max(WalComparison(mode, args.paced).run() for mode in args.modes))
