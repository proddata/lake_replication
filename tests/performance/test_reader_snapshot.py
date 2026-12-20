"""Offline checks for the native snapshot diagnostic's SQL and epoch oracle."""
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock, patch

with patch.object(sys, 'path', [str(Path(__file__).resolve().parents[1] / 'local_iceberg'), *sys.path]):
    import wal_direct_reader_snapshot as snapshot


class ReaderSnapshotTests(unittest.TestCase):
    def test_epoch_requires_exactly_one_matching_pair(self):
        self.assertEqual(snapshot.consistent_epoch(['0|0']), 0)
        self.assertEqual(snapshot.consistent_epoch(['28|28']), 28)
        for rows in ([], ['1|2'], ['|'], ['3|'], ['1|1', '1|1'], ['1|1|1'], ['t']):
            with self.subTest(rows=rows):
                self.assertIsNone(snapshot.consistent_epoch(rows))

    def test_matrix_prepares_both_controls_once_and_explains_executions(self):
        session = Mock()
        session.query.return_value = ['[', '{"Plan": {}}', ']']
        plans = {}
        queries = snapshot.reader_statements(session, snapshot.MATRIX, plans)
        calls = [args[0][0] for args in session.query.call_args_list]
        self.assertEqual(len(plans), 8)
        self.assertEqual(len(calls), 12)
        for index, schema in enumerate(('public', 'iceberg_mirror')):
            for kind in ('join', 'subquery'):
                sql = queries[kind][index]
                self.assertIn(schema + '.a', sql)
                self.assertIn(schema + '.b', sql)
                name = f'snapshot_{schema}_prepared_{kind}'
                self.assertEqual(calls.count(f'PREPARE {name} AS {sql}'), 1)
                self.assertEqual(queries['prepared_' + kind][index], f'EXECUTE {name}')
                self.assertIn(f'EXPLAIN(VERBOSE,FORMAT JSON) EXECUTE {name}', calls)

    def test_existing_controls_have_no_extra_reader_statements(self):
        session = Mock()
        for mode in ('alternate', 'original', 'detailed'):
            probe = snapshot.ReaderSnapshotProbe(query_mode=mode)
            self.assertEqual(snapshot.reader_statements(session, probe.modes, {}), {})
        session.query.assert_not_called()
