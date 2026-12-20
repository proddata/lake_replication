#!/usr/bin/env python3
"""Overlap native snapshot exports for independent streams on one primary."""
from contextlib import ExitStack
import re
import sys

from wal_direct import ROOT
from wal_direct_snapshot import SnapshotProbe


class ParallelSnapshot(SnapshotProbe):
    def exercise(self):
        self.sql((ROOT / 'tests/direct_management/managed_admission.sql').read_text())
        denied = self.sql('SELECT lake_replication.assert_native_worker(0,1)', required=False)
        self.check('missing managed service is denied', denied.returncode != 0 and
                   'native worker is stopped or obsolete' in denied.stderr, True)
        install = (ROOT / 'experiments/wal_direct/install.sql').read_text()
        with ExitStack() as cleanup:
            workers = {}
            for table in ('a', 'b'):
                control = f'lake_direct_parallel_{table}'
                slot = f'parallel_slot_{table}'
                publication = f'parallel_pub_{table}'
                mirror = f'parallel_mirror_{table}'
                self.sql(f"""CREATE TABLE {table}(id bigint PRIMARY KEY,note text);
                    INSERT INTO {table} VALUES (1,'snapshot');
                    CREATE PUBLICATION {publication} FOR TABLE {table};
                    SELECT pg_create_logical_replication_slot('{slot}','pgoutput');""")
                self.sql(re.sub(r'(?<![a-z_])lake_direct(?![a-z_])', control, install))
                workers[table] = (control, slot, publication, mirror)
            processes = []
            for table, (control, slot, publication, mirror) in workers.items():
                process, log, path = self.start_init(f'parallel-{table}',
                    LAKE_DIRECT_CONTROL_SCHEMA=control, LAKE_DIRECT_SLOT=slot,
                    LAKE_DIRECT_PUBLICATION=publication, LAKE_DIRECT_TARGET_SCHEMA=mirror,
                    LAKE_DIRECT_SLOT_PROVISIONING='preprovisioned', LAKE_DIRECT_SNAPSHOT_PAUSE_MS='8000')
                cleanup.callback(log.close)
                cleanup.callback(self.stop_initializer, process)
                processes.append((process, path))
            for _, path in processes:
                self.wait_log(path, 'direct_snapshot_acquired')
            for control, _, _, mirror in workers.values():
                self.check(f'{control} has no activation before cutover',
                           self.value(f'SELECT count(*) FROM {control}.stream'), '0')
                self.check(f'{mirror} is invisible before cutover',
                           self.value(f"SELECT to_regnamespace('{mirror}') IS NULL"), 't')
            self.sql("INSERT INTO a VALUES (2,'after export'); INSERT INTO b VALUES (2,'after export')")
            for process, path in processes:
                self.check(f'{path.stem} completed', process.wait(timeout=30), 0)
        for table, (control, slot, publication, mirror) in workers.items():
            self.check(f'{table} owns its slot and publication', self.value(f"""SELECT
                (slot_name='{slot}' AND publication='{publication}')::text FROM {control}.stream"""), 'true')
            self.check(f'{table} copied only snapshot rows', self.value(f'SELECT note FROM {mirror}.{table}'), 'snapshot')
            self.command(self.worker(LAKE_DIRECT_CONTROL_SCHEMA=control))
            self.check(f'{table} mirror matches source', self.value(f'''SELECT NOT EXISTS(
                (TABLE public.{table} EXCEPT ALL TABLE {mirror}.{table}) UNION ALL
                (TABLE {mirror}.{table} EXCEPT ALL TABLE public.{table}))'''), 't')
            self.check(f'{table} published pending commit once', self.value(f'SELECT commits FROM {control}.stream'), '1')
            self.wait(f'SELECT confirmed_flush_lsn=published_lsn FROM {control}.stream '
                      'JOIN pg_replication_slots USING(slot_name)', 't')
        self.journal_empty()

    @staticmethod
    def stop_initializer(process):
        if process.poll() is None:
            process.kill()
            process.wait(timeout=10)


if __name__ == '__main__':
    sys.exit(ParallelSnapshot().run())
