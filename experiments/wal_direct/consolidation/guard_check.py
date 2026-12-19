#!/usr/bin/env python3
"""Reject unsafe grouped WAL windows on a disposable mirror, then replay retained WAL."""
import sys

from wal_check import HERE, WalComparison


class GuardProbe(WalComparison):
    def __init__(self):
        super().__init__('grouped', False)
        self.evidence.update(scope=__doc__, recovery='manual fixture-only SQL switch for key change '
                             'and truncate, restore target default, stop on source descriptor drift')

    def snapshot(self):
        # Include the entire control row and both row multisets, including NULLs.
        return self.value("""SELECT jsonb_build_object('stream',to_jsonb(s),
            'feedback',r.confirmed_flush_lsn,
            'a',(SELECT jsonb_agg(to_jsonb(a) ORDER BY id,note) FROM iceberg_mirror.a a),
            'b',(SELECT jsonb_agg(to_jsonb(b) ORDER BY id,note) FROM iceberg_mirror.b b))
            FROM lake_direct.stream s JOIN pg_replication_slots r USING(slot_name)""")

    def reject(self, name, change, error):
        before = self.snapshot()
        if not before:
            raise AssertionError('missing control row or slot')
        # Include a valid earlier commit in the same publication window. Neither
        # commit may become visible or be acknowledged on either attempt.
        self.sql(f"BEGIN; UPDATE b SET note='{name}' WHERE id=1; COMMIT; "
                 f"BEGIN; {change}; COMMIT;")
        for attempt in (1, 2):
            result = self.command(self.worker(LAKE_DIRECT_MAX_COMMITS='2',
                                  LAKE_DIRECT_PUBLISH_INTERVAL_MS='60000'), required=False)
            label = f'{name}-{attempt}'
            (self.output / f'{label}.log').write_text(result.stderr)
            self.check(f'{label} rejects the expected operation', result.returncode != 0 and
                       error in result.stderr and 'transactions=1' in result.stderr and
                       'direct_published ' not in result.stderr, True)
            self.check(f'{label} preserves receipt, feedback and both mirrors', self.snapshot(), before)

    def recover(self, name, expected):
        self.run_group(2)
        self.check(f'{name} replays both commits exactly once', self.counts(), expected)
        self.check(f'{name} feedback catches up', self.feedback(), self.state())

    def exercise(self):
        self.evidence['direct_binary_sha256'] = self.command(
            self.compose + ['exec', '-T', 'postgres', 'sha256sum', '/usr/local/bin/lake-replication-direct']
        ).stdout.split()[0]
        self.bootstrap()
        self.equal()
        # Only the disposable fixture swaps SQL, with no active worker. Never
        # advance the slot or edit progress to get past a rejected window.
        install = (HERE.parent / 'install.sql').read_text()
        start = install.index('CREATE FUNCTION lake_direct.publish(')
        end = install.index('CREATE FUNCTION lake_direct.finish_large(', start)
        ordered = install[start:end].replace('CREATE FUNCTION', 'CREATE OR REPLACE FUNCTION', 1)
        grouped = (HERE / 'publish.sql').read_text()
        for name, change, expected in [
            ('key-change', 'UPDATE a SET id=50 WHERE id=1', (2, 1)),
            ('truncate', "TRUNCATE a; INSERT INTO a VALUES (51,'new')", (4, 2)),
        ]:
            self.reject(name, change, 'unsupported fold change')
            self.sql(ordered)
            self.recover(name, expected)
            self.sql(grouped)

        self.sql("ALTER FOREIGN TABLE iceberg_mirror.a ALTER COLUMN note SET DEFAULT 'unsafe'")
        self.reject('target-default', "INSERT INTO a VALUES (52,'valid')",
                    'direct prototype target is outside the qualified subset')
        self.sql('ALTER FOREIGN TABLE iceberg_mirror.a ALTER COLUMN note DROP DEFAULT')
        self.recover('target-default', (6, 3))
        self.check('repaired target uses grouped publisher', self.value(
            "SELECT last_digest LIKE 'fold-v1:%' FROM lake_direct.stream"), 't')

        # Incompatible source WAL requires a rebuild outside this fixture.
        self.reject('source-drift', "ALTER TABLE a ADD COLUMN extra text; "
                    "INSERT INTO a VALUES (53,'changed','extra')", 'frozen relation descriptor changed')
        self.journal_empty()
        self.sql("SELECT pg_drop_replication_slot('wal_direct_slot')")


if __name__ == '__main__':
    sys.exit(GuardProbe().run())
