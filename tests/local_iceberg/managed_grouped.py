#!/usr/bin/env python3
"""Run the installed managed lifecycle with an ordered or grouped writer."""
import os
import sys

from managed_native import ManagedNative


class ManagedGrouped(ManagedNative):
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
        self.evidence['final_native_rows'] = self.value('''
            SELECT jsonb_agg(to_jsonb(m) ORDER BY id,note)::text
            FROM native_mirror.native_source m
        ''')
        self.check('original source commit count',
                   self.value(f'SELECT commits FROM lake_direct_{subscription}.stream'), '6')
        super().drop_and_verify(subscription)


if __name__ == '__main__':
    sys.exit(ManagedGrouped().run())
