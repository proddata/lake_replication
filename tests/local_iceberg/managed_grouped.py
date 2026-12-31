#!/usr/bin/env python3
"""Run the installed managed lifecycle with an ordered or grouped writer."""
import os
import sys

from managed_native import ManagedNative
from managed_runtime import configure_ordered_projection


class FeedbackCrash:
    def crash_before_feedback(self, subscription, slot, *, while_stopped=None):
        sender = int(self.value(slot))
        stream = f'lake_direct_{subscription}.stream'
        self.command(self.compose + ['exec', '-T', '-u', 'root', 'postgres', 'sh', '-ec', r"""
            worker=/usr/local/bin/lake-replication-direct
            mv "$worker" "$worker.real"
            cat > "$worker" <<'WRAPPER'
#!/bin/sh
worker=/usr/local/bin/lake-replication-direct
if mkdir /tmp/m2-feedback-injected 2>/dev/null; then
    export LAKE_DIRECT_EXIT_BEFORE_FEEDBACK=1
else
    while [ ! -f /tmp/m2-feedback-release ]; do sleep 0.1; done
fi
exec "$worker.real" "$@"
WRAPPER
            chmod 755 "$worker"
        """])
        self.sql('ALTER SUBSCRIPTION managed_native DISABLE')
        self.wait(f'SELECT ({slot}) IS NULL', 't')
        self.sql('ALTER SUBSCRIPTION managed_native ENABLE')
        self.wait(f'SELECT coalesce(({slot}) <> {sender},false)', 't')
        injected_sender = int(self.value(slot))
        prior = int(self.value(f'SELECT commits FROM {stream}'))
        self.sql("INSERT INTO native_source VALUES (102,'recover committed batch')")
        self.wait(f'SELECT ({slot}) IS NULL', 't')
        self.native_equal()
        self.wait(f'SELECT commits FROM {stream}', str(prior + 1))
        boundary = f"FROM pg_replication_slots JOIN {stream} USING(slot_name)"
        self.check('commit is durable before WAL feedback', self.value(
            'SELECT confirmed_flush_lsn < replay_lsn AND replay_lsn=published_lsn ' + boundary), 't')
        self.evidence['before_replacement_feedback'] = self.value(
            "SELECT json_build_object('confirmed_flush',confirmed_flush_lsn, "
            "'published',published_lsn,'replay_floor',replay_lsn)::text " + boundary)
        if while_stopped is not None:
            while_stopped()
        self.command(self.compose + ['exec', '-T', '-u', 'postgres', 'postgres',
                                     'touch', '/tmp/m2-feedback-release'])
        self.wait(f'SELECT coalesce(({slot}) <> {injected_sender},false)', 't')
        self.native_equal()
        self.wait(f'SELECT commits FROM {stream}', str(prior + 1))
        self.wait_feedback(subscription)


class ManagedGrouped(FeedbackCrash, ManagedNative):
    def __init__(self):
        super().__init__()
        self.strategy = os.environ['LAKE_NATIVE_TEST_STRATEGY']
        if self.strategy not in ('ordered', 'grouped'):
            raise ValueError('expected ordered or grouped strategy')
        self.evidence['publication_strategy'] = self.strategy

    def step(self, name, action):
        result = super().step(name, action)
        if name == 'automatic CDC':
            super().step('select publication strategy through controller', self.select_strategy)
        return result

    def select_strategy(self):
        subscription = int(self.value('''
            SELECT subscription_id FROM lake_replication.subscriptions
            WHERE subscription_name='managed_native'
        '''))
        self.sql('ALTER SUBSCRIPTION managed_native DISABLE')
        slot = "SELECT active FROM pg_replication_slots WHERE slot_name='managed_native'"
        self.wait(f'SELECT NOT ({slot})', 't')
        if self.candidate_image:
            configure_ordered_projection(self, enable=self.strategy == 'ordered')
        self.sql(f"SELECT lake_replication.set_native_publication_strategy({subscription}, '{self.strategy}')")
        self.sql('ALTER SUBSCRIPTION managed_native ENABLE')
        self.wait(slot, 't')
        self.sql('''
            BEGIN;
            INSERT INTO native_source VALUES (99,'cancel'), (100,'first');
            UPDATE native_source SET note=NULL WHERE id=100;
            DELETE FROM native_source WHERE id=99;
            COMMIT;
        ''')
        self.native_equal()
        self.wait(f'SELECT commits FROM lake_direct_{subscription}.stream', '1')

    def drop_and_verify(self, subscription):
        self.change_and_wait(
            'UPDATE native_source SET id=101 WHERE id=100')
        self.change_and_wait(
            'BEGIN; TRUNCATE native_source; INSERT INTO native_source VALUES (101,NULL); COMMIT')
        self.wait_feedback(subscription)
        if os.environ.get('LAKE_NATIVE_TEST_FEEDBACK_CRASH') == '1':
            self.crash_before_feedback(subscription,
                "SELECT active_pid FROM pg_replication_slots WHERE slot_name='managed_native'")
        self.evidence['final_native_rows'] = self.value('''
            SELECT jsonb_agg(to_jsonb(m) ORDER BY id,note)::text
            FROM native_mirror.native_source m
        ''')
        self.check('original source commit count',
                   self.value(f'SELECT commits FROM lake_direct_{subscription}.stream'), '7' if os.environ.get('LAKE_NATIVE_TEST_FEEDBACK_CRASH') == '1' else '6')
        super().drop_and_verify(subscription)


if __name__ == '__main__':
    sys.exit(ManagedGrouped().run())
