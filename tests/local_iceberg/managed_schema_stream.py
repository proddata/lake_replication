#!/usr/bin/env python3
"""Replay queued and current descriptors through the installed private streaming worker."""
import sys

from managed_native_streaming import ManagedStreaming


class SchemaStream(ManagedStreaming):
    native_options = "lake_schema_evolution='additive',"

    def exercise_streaming(self, subscription, scope, generation):
        self.evidence['scope'] = __doc__
        before = self.progress(scope, 'before queued append')
        self.sql("""
            INSERT INTO native_source SELECT i,repeat(md5(i::text),32) FROM generate_series(1000,2023) i;
            ALTER TABLE native_source ADD COLUMN amount numeric(18,4), ADD COLUMN code varchar(12);
            INSERT INTO native_source
                SELECT i,repeat(md5(i::text),32),i/10000.0,'new' FROM generate_series(2024,3047) i;
        """)
        with self.stream_worker('append-exit', scope, generation, 1, exit_before_feedback=True):
            pass
        held = self.progress(scope, 'old descriptor published before feedback')
        self.check('only the queued transaction reached the receipt in multiple chunks',
                   (held['commits'] - before['commits'], held['chunks'] > 1, held['feedback']),
                   (1, True, before['feedback']))
        self.check('queued rows leave new fields null and the next commit is absent', self.value("""
            SELECT count(*)=1024 AND max(id)=2023 AND count(amount)=0 AND count(code)=0
            FROM native_mirror.native_source WHERE id>=1000"""), 't')
        self.wait("SELECT NOT active FROM pg_replication_slots WHERE slot_name='managed_native'", 't')
        with self.stream_worker('append-restart', scope, generation, 1):
            pass
        self.wait_feedback(subscription)
        final = self.progress(scope, 'new descriptor after restart')
        self.check('two exact receipts and replay caught up after replacement',
                   (final['commits'] - before['commits'], final['publications'] - before['publications'],
                    final['chunks'] > 1, final['replay'], final['feedback']),
                   (2, 2, True, final['published'], final['published']))
        self.native_equal()


if __name__ == '__main__':
    sys.exit(SchemaStream().run())
