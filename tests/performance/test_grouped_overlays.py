"""Check drift guards and invariants of the private publication overlays."""
import importlib.util
from pathlib import Path
import unittest

HERE = Path(__file__).resolve().parents[2] / 'experiments/wal_direct/consolidation'


def load(name):
    spec = importlib.util.spec_from_file_location(name, HERE / (name+'.py'))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class GroupedOverlays(unittest.TestCase):
    def test_filter_preserves_exact_counts_and_uses_all_required_keys(self):
        build = load('bounded').bounded_sql
        source = (HERE / 'fold.sql').read_bytes()
        with self.assertRaises(ValueError):
            build(source + b'-- changed')
        sql = build(source)
        self.assertIn('min(g.id), max(g.id)', sql)
        self.assertIn('jsonb_to_recordset(required_counts)', sql)
        self.assertIn('WHERE g.rel = target.rel', sql)
        self.assertIn('WHERE id BETWEEN %L::bigint AND %L::bigint', sql)
        self.assertIn('HAVING count(mirror.id) <> g.expected', sql)
        self.assertIn('LEFT JOIN', sql)

    def test_fallback_preserves_original_receipt_and_checkpoint(self):
        build = load('fallback').fallback_sql
        source = (HERE / 'publish.sql').read_bytes()
        with self.assertRaises(ValueError):
            build(source + b'-- changed')
        sql = build(source)
        self.assertEqual(source.decode().split('receipt :=')[1].split('    reduced :=')[0].strip(),
                         sql.split('receipt :=')[1].split('    SELECT count(*), min(seq)')[0].strip())
        self.assertEqual(source.decode().split('UPDATE lake_direct.stream')[1],
                         sql.split('UPDATE lake_direct.stream')[1])
        self.assertLess(sql.index('fold_changes(guards,false)'),sql.index('reduced := p_changes'))
        self.assertNotIn('EXCEPTION WHEN', sql)


class ObservedLag(unittest.TestCase):
    def test_repeated_samples_and_final_group(self):
        lag = load('lag')
        source = [[1, .25, 0], [2, .5, 0], [3, 1.25, 0]]
        first = dict(seconds=1, commits=2, published_lsn='1/0', feedback_lsn='0/FFFFFFFF')
        final = dict(first, seconds=2.5, commits=3, published_lsn='1/10')
        self.assertEqual(lag.observed_lag(source, [first, first, final], 3),
                         dict(p50=.75, p95=1.25, p99=1.25, maximum=1.25))
        for invalid in [[first], [dict(first, feedback_lsn='1/1'), final], [final, first]]:
            with self.assertRaises(ValueError):
                lag.observed_lag(source, invalid, 3)
