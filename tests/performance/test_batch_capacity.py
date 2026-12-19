"""Offline guards for the private 128-commit ordinary direct overlay."""
import hashlib
import importlib.util
from pathlib import Path
import re
import subprocess
import unittest

ROOT = Path(__file__).resolve().parents[2]
EXPERIMENT = ROOT / 'experiments/wal_direct/batch_capacity'
spec = importlib.util.spec_from_file_location('capacity', EXPERIMENT / 'publication.py')
capacity = importlib.util.module_from_spec(spec)
spec.loader.exec_module(capacity)


class CapacityTests(unittest.TestCase):
    def test_worker_overlay_only_raises_ceiling(self):
        recipe = (EXPERIMENT / 'Dockerfile').read_text()
        src = (ROOT / 'worker/src/direct.rs').read_bytes()
        edit = re.search("sed -i '([^']+)' worker/src/direct.rs", recipe)[1]
        changed = subprocess.run(['sed', edit], input=src, capture_output=True, check=True).stdout
        self.assertEqual(changed, src.replace(b'1..=32).contains(&max_batch_transactions)',
                                              b'1..=128).contains(&max_batch_transactions)'))
        self.assertNotEqual(src, changed)
        self.assertIn(b'.unwrap_or("32".into())', changed)
        for source in (src, changed):
            self.assertIn(hashlib.sha256(source).hexdigest() + '  worker/src/direct.rs', recipe)

    def test_publish_guard_is_the_only_sql_change(self):
        source = (EXPERIMENT.parent / 'install.sql').read_bytes()
        sql = capacity.publication_sql(source)
        self.assertIn('p_transactions NOT BETWEEN 1 AND 128', sql)
        self.assertIn('jsonb_array_length(p_changes)>4096', sql)
        self.assertIn('octet_length(p_changes::text)>8388608', sql)
        original = sql.replace('CREATE OR REPLACE FUNCTION', 'CREATE FUNCTION').replace('AND 128 THEN', 'AND 32 THEN')
        self.assertIn(original.encode(), source)
        with self.assertRaises(ValueError):
            capacity.publication_sql(source + b'-- drift')
