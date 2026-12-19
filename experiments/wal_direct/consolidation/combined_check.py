#!/usr/bin/env python3
"""Exercise range validation, grouping and ordered fallback in one WAL fixture."""
import hashlib
import sys

from bounded import bounded_sql
from fallback_check import Fallback
from wal_check import HERE


class Combined(Fallback):
    def bootstrap(self):
        super().bootstrap()
        overlay = bounded_sql((HERE / 'fold.sql').read_bytes())
        self.sql(overlay)
        self.evidence.update(scope=__doc__,
                             bounded_sql_sha256=hashlib.sha256(overlay.encode()).hexdigest())


if __name__ == '__main__':
    sys.exit(Combined().run())
