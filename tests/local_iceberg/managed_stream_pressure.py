#!/usr/bin/env python3
"""Exercise installed native streaming extent refusal and same-generation WAL replay."""
from contextlib import closing
import argparse
import json
from pathlib import Path
import re
import sys

from managed_native_streaming import ManagedStreaming
from session import Session
from probe import ROOT


class ManagedStreamPressure(ManagedStreaming):
    spill_root = '/tmp/managed-stream-pressure'

    def __init__(self, *, check_headroom=False, exhaust=False):
        super().__init__()
        self.check_headroom = check_headroom
        self.exhaust = exhaust
        self.free_floor = None
        if exhaust:
            self.compose += ['-f', str(ROOT / 'deploy/local/spill-disk.compose.yml')]
            self.spill_root = '/spill-budget/managed'
            self.free_floor = 1 << 20

    def compete(self, writer, xid, scope, generation, baseline, digest):
        script = Path(__file__).with_name('spill_competitor.py').read_text()
        samples = self.evidence['physical_pressure'] = {}
        for index, resource in enumerate(('byte', 'inode')):
            with self.stream_worker('managed-full-' + resource, scope, generation, 1,
                                    min_free_bytes=self.free_floor, exhausted_resource=resource,
                                    extent_bytes=4 << 20) as (process, path):
                if index == 0:
                    writer.query("""INSERT INTO native_source
                        SELECT i,repeat(md5(i::text),32) FROM generate_series(1000,1255) i""")
                self.wait_spill(process, path, xid)
                sample = json.loads(self.command(self.container + ['python3', '-c', script, resource]).stdout)
                samples[resource] = sample
                self.check('competitor reaches ENOSPC on ' + resource + ' exhaustion',
                           (sample['errno'], sample['free_' + resource + 's']), (28, 0))
                start = 1256 + index * 256
                writer.query(f"""INSERT INTO native_source
                    SELECT i,repeat(md5(i::text),32) FROM generate_series({start},{start+255}) i""")
            self.command(self.container + ['python3', '-c',
                         "import shutil; shutil.rmtree('/spill-budget/competitor')"])
            self.wait("SELECT NOT active FROM pg_replication_slots WHERE slot_name='managed_native'", 't')
            self.check(resource + ' exhaustion preserves receipt and feedback',
                       (self.progress(scope, 'after ' + resource + ' exhaustion'),
                        self.value(f'SELECT last_digest FROM {scope}.stream')), (baseline, digest))
            self.check_spill_released(resource + ' exhaustion')
            self.check(resource + ' exhaustion leaves open rows invisible',
                       self.value('SELECT count(*) FROM native_mirror.native_source WHERE id>=1000'), '0')

    def check_spill_released(self, phase):
        claims = self.command(self.container + [
            'find', self.spill_root + '/data', '-maxdepth', '1', '-name', 'spill-*', '-print'
        ]).stdout.splitlines()
        self.check(phase + ' releases every spill claim', claims, [])

    def exercise_streaming(self, subscription, scope, generation):
        refused_extent = 65536
        replay_extent = 4 * 1024 * 1024
        self.evidence['spill_extents'] = {'refusal': refused_extent, 'replay': replay_extent}
        baseline = self.progress(scope, 'before extent refusal')
        digest_query = f'SELECT last_digest FROM {scope}.stream'
        digest = self.value(digest_query)
        with closing(Session(self.sql_args())) as writer:
            xid, = writer.query('BEGIN; SELECT pg_current_xact_id()::xid::text')
            if self.exhaust:
                self.compete(writer, xid, scope, generation, baseline, digest)
            start = 1768 if self.exhaust else 1000
            writer.query(f"""INSERT INTO native_source
                SELECT i,repeat(md5(i::text),32) FROM generate_series({start},2023) i;
                COMMIT""")
        self.check('the source committed the complete pressure transaction',
                   self.value('SELECT count(*) FROM native_source WHERE id BETWEEN 1000 AND 2023'), '1024')

        if self.check_headroom:
            # Raise the floor on the disposable worker. Do not consume space
            # on the host or write filler objects to the database volume.
            data = self.spill_root + '/data'
            stat = 'import os,sys; s=os.statvfs(sys.argv[1]); print(s.f_bavail*s.f_frsize)'
            available = int(self.command(self.container + ['python3', '-c', stat, data]).stdout)
            floor = 1 << 40
            self.check('private fixture has less free space than the maximum test floor', available < floor, True)
            self.evidence['headroom_probe'] = dict(available_bytes=available, min_free_bytes=floor)
            with self.stream_worker('managed-headroom', scope, generation, 1, refuse_headroom=floor):
                pass
            self.check('headroom refusal preserves receipt and feedback',
                       (self.progress(scope, 'after headroom refusal'), self.value(digest_query)), (baseline, digest))
            self.check('no owner or reservation created when enrollment is refused',
                       self.command(self.container + ['ls', '-A', data]).stdout.strip(), '')
            self.check('no pressure rows are visible after headroom refusal',
                       self.value('SELECT count(*) FROM native_mirror.native_source WHERE id>=1000'), '0')

        with self.stream_worker('managed-extent-refusal', scope, generation, 1,
                                min_free_bytes=self.free_floor, extent_bytes=refused_extent, expect_extent_failure=True):
            pass
        self.wait("SELECT NOT active FROM pg_replication_slots WHERE slot_name='managed_native'", 't')
        refused = self.progress(scope, 'after extent refusal')
        self.check('extent refusal preserves publication receipt, replay floor and feedback',
                   (refused, self.value(digest_query)), (baseline, digest))
        self.check('extent refusal leaves the mirror at its previous contents', self.value('''
            WITH previous AS (SELECT * FROM native_source WHERE id NOT BETWEEN 1000 AND 2023)
            SELECT NOT EXISTS (
                (TABLE previous EXCEPT ALL TABLE native_mirror.native_source)
                UNION ALL
                (TABLE native_mirror.native_source EXCEPT ALL TABLE previous))
        '''), 't')
        self.check_spill_released('handled refusal')

        with self.stream_worker('managed-extent-replay', scope, generation, 1,
                                min_free_bytes=self.free_floor, extent_bytes=replay_extent) as (_, path):
            pass
        log = path.read_text()
        segments = re.findall(rf'^direct_spilled xid={xid} rows=[1-9]\d* bytes=[1-9]\d*$', log, re.MULTILINE)
        self.evidence['replayed_segments'] = len(segments)
        self.check('replacement reconstructs multiple WAL segments from the durable replay floor',
                   ('streaming=1 replay_lsn=' + baseline['replay'] in log, len(segments) > 1), (True, True))
        self.check('replacement keeps the same launch generation', self.value(f'''
            SELECT config_generation FROM lake_replication.worker_launch_config
            WHERE subscription_id={subscription}
        '''), str(generation))
        self.wait_feedback(subscription)
        final = self.progress(scope, 'after extent recovery')
        self.check('replacement publishes one receipt in multiple chunks and then acknowledges WAL',
                   (final['commits'] - baseline['commits'],
                    final['publications'] - baseline['publications'], final['chunks'] > 1,
                    final['published'] != baseline['published'], self.value(digest_query) != digest,
                    final['replay'], final['feedback']),
                   (1, 1, True, True, True, final['published'], final['published']))
        self.check_spill_released('successful replay')
        self.native_equal()
        self.check('same-generation replay publishes all pressure rows exactly once',
                   self.value('SELECT count(*) FROM native_mirror.native_source WHERE id BETWEEN 1000 AND 2023'), '1024')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--exhaust', action='store_true',
                      help='exhaust bytes and inodes on a private, bounded tmpfs during active spill')
    mode.add_argument('--check-headroom', action='store_true',
                        help='also require refusal at a 1 TiB free-space floor on a smaller Docker volume')
    sys.exit(ManagedStreamPressure(**vars(parser.parse_args())).run())
