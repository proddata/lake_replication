#!/usr/bin/env python3
"""Exercise installed mirror routing through a pool of real PostgreSQL sessions."""
from collections import deque
from contextlib import closing, contextmanager
import json
import sys

from managed_pilot_rehearsal import PilotRehearsal, rows_query


class ReaderPool:
    """A fixed-size, in-process test pool using the persistent psql harness."""

    def __init__(self, connect, size=2):
        self.connect = connect
        self.size = size
        self.available = deque()
        self.borrowed = 0

    @contextmanager
    def checkout(self):
        if self.available:
            reader = self.available.popleft()
        elif self.borrowed < self.size:
            reader = self.connect()
        else:
            raise RuntimeError('all pooled PostgreSQL sessions are in use')
        self.borrowed += 1
        try:
            yield reader
        finally:
            self.borrowed -= 1
            self.available.append(reader)

    def recycle(self):
        if self.borrowed:
            raise RuntimeError('drain reader checkouts before recycling')
        while self.available:
            self.available.popleft().close()

    def close(self):
        self.recycle()


class PooledReaderRehearsal(PilotRehearsal):
    def verify_boundary(self, phase, xid, native_commits):
        expected = super().verify_boundary(phase, xid, native_commits)
        if phase == 'before_cutover':
            self.exercise_pool(expected)
        return expected

    def exercise_pool(self, expected):
        self.evidence['scope'] = __doc__
        self.evidence['unqualified'] = [
            item for item in self.evidence['unqualified'] if item != 'external routing or connection pools'
        ] + ['third-party pooler, pool routing configuration and production traffic']
        self.evidence['pooled_routes'] = {}
        self.route_to('native_mirror')
        with closing(ReaderPool(self.open_reader)) as pool:
            direct = self.inspect_pool(pool, 'original_direct', 'native_mirror', expected, fresh=True)
            self.route_to('iceberg_mirror')
            stale_direct = self.inspect_pool(pool, 'stale_after_switch', 'native_mirror', expected, fresh=False)
            self.check('new checkouts still borrow both old direct backends', sorted(stale_direct), sorted(direct))
            pool.recycle()
            journal = self.inspect_pool(pool, 'after_switch_recycle', 'iceberg_mirror', expected, fresh=True)
            self.check('the switch reopened both PostgreSQL sessions', direct.isdisjoint(journal), True)

            self.route_to('native_mirror')
            stale_journal = self.inspect_pool(pool, 'stale_after_rollback', 'iceberg_mirror', expected, fresh=False)
            self.check('new checkouts still borrow both old journaled backends', sorted(stale_journal), sorted(journal))
            pool.recycle()
            restored = self.inspect_pool(pool, 'after_rollback_recycle', 'native_mirror', expected, fresh=True)
            self.check('rollback reopened both PostgreSQL sessions',
                       restored.isdisjoint(direct | journal), True)

    def inspect_pool(self, pool, phase, schema, expected, *, fresh):
        # Hold two simultaneous checkouts so each sample covers both retained
        # server sessions without assuming backend PID assignment order.
        with pool.checkout() as first, pool.checkout() as second:
            identities = [self.inspect_reader(phase, reader, schema, expected, fresh)
                          for reader in (first, second)]
        self.evidence['pooled_routes'][phase] = identities
        observed = {(entry['pid'], entry['backend_start']) for entry in identities}
        self.check(phase + ' inspected two distinct physical backends', len(observed), 2)
        return observed

    def inspect_reader(self, phase, reader, schema, expected, fresh):
        # A backend's qualified table identities and its prepared-statement
        # catalog expose stale routing even when the two mirrors are equal.
        identity, = reader.query(f'''SELECT jsonb_build_object(
            'pid',a.pid,'backend_start',a.backend_start,'role',current_user,
            'schema',current_schema(),'read_only',current_setting('transaction_read_only'),
            'snapshot',current_setting('lake_direct.statement_snapshot'),
            'table_a',to_regclass('a')='{schema}.a'::regclass,
            'table_b',to_regclass('b')='{schema}.b'::regclass,
            'prepared',EXISTS (SELECT FROM pg_prepared_statements WHERE name='pilot_read'))
            FROM pg_stat_activity a WHERE a.pid=pg_backend_pid()''')
        identity = json.loads(identity)
        keys = ('role', 'schema', 'read_only', 'snapshot', 'table_a', 'table_b', 'prepared')
        self.check(phase + ' PostgreSQL session state', [identity[key] for key in keys],
                   ['pilot_reader', schema, 'on', 'on', True, True, not fresh])
        if fresh:
            reader.query(f'PREPARE pilot_read AS {rows_query()}')
        rows, = reader.query('EXECUTE pilot_read')
        self.check(phase + ' exact rows from both mirror tables', json.loads(rows), expected)
        return identity


if __name__ == '__main__':
    sys.exit(PooledReaderRehearsal().run())
