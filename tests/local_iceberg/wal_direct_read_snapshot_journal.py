#!/usr/bin/env python3
"""Managed journal regression with both private native experiments enabled."""
import argparse
import json
import os
import sys

from wal_direct_selective_journal import SelectedTypes, SelectedLifecycle


class StatementSnapshot:
    def start_subscription(self):
        self.evidence['reader_snapshot_native_runtime'] = json.loads(self.command([
            'docker', 'run', '--rm', '--entrypoint', 'cat', os.environ['PUSH_PG_LAKE_IMAGE'],
            '/usr/share/pg_lake/lake-direct-read-snapshot.json']).stdout)
        self.sql("ALTER DATABASE capture SET lake_direct.statement_snapshot='on'")
        self.evidence['statement_snapshot'] = True
        return super().start_subscription()


class SnapshotTypes(StatementSnapshot, SelectedTypes):
    pass


class SnapshotLifecycle(StatementSnapshot, SelectedLifecycle):
    pass


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--case', choices=['types', 'full', 'lifecycle'], default='types')
    args = parser.parse_args()
    if args.case == 'full':
        os.environ['LOCAL_ICEBERG_FULL_IDENTITY'] = '1'
    sys.exit((SnapshotLifecycle() if args.case == 'lifecycle' else SnapshotTypes()).run())
