import importlib.util
from pathlib import Path
import unittest

PATH = Path(__file__).resolve().parents[2] / 'experiments/wal_direct/loader_probe/plans.py'
SPEC = importlib.util.spec_from_file_location('loader_plans', PATH)
plans = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(plans)


class LoaderPlans(unittest.TestCase):
    def test_scan_filter_and_loop_counts(self):
        scan = {'Node Type': 'Index Scan', 'Relation Name': 'data_file_column_stats',
                'Actual Rows': 4, 'Actual Loops': 3, 'Shared Hit Blocks': 12,
                'Shared Read Blocks': 1, 'Rows Removed by Filter': 2}
        result, = plans.scans({'Plans': [scan]})
        self.assertEqual(result['output'], 12)
        self.assertEqual(result['removed_filter'], 6)
        self.assertEqual(result['hits'], 12)

    def test_selective_clause_does_not_change_locked_file_subquery(self):
        query = PATH.with_name('loader.sql').read_text()
        self.assertEqual(query.count('/*SELECTIVE*/'), 1)
        self.assertEqual(query.count('LEFT JOIN'), 2)
        self.assertLess(query.index('FOR UPDATE'), query.index('LEFT JOIN'))
        self.assertLess(query.index('data_file_column_stats'), query.index('/*SELECTIVE*/'))

    def test_join_filter_removals_are_separate_from_scan_filters(self):
        tree = {'Plans': [{'Join Type': 'Left', 'Node Type': 'Nested Loop',
                           'Actual Rows': 5, 'Actual Loops': 2, 'Rows Removed by Join Filter': 13}]}
        self.assertEqual(list(plans.joins(tree)), [dict(kind='Left', operation='Nested Loop', output=10, removed=26)])
