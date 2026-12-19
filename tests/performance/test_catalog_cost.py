"""Offline checks for the mixed workload catalog cost probe."""
import importlib.util
from pathlib import Path
import unittest

PATH = Path(__file__).resolve().parents[2] / 'experiments/wal_direct/stage_profile/catalog_cost.py'
SPEC = importlib.util.spec_from_file_location('catalog_cost', PATH)
probe = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(probe)


def publication(window, index, count, amount, cpu):
    loader = dict(name='catalog_load', calls=4 * count + 2, amount=amount,
                  backend_cpu_seconds=cpu, self_wall_seconds=cpu)
    stages = [loader, dict(name='native_table_lock', self_wall_seconds=.001),
              dict(name='engine_wait', self_wall_seconds=.05)]
    return dict(boundary=f'{window}:0/{index}:{count}', completed_epoch=10, wall_seconds=1,
                stages=stages, exit_code=0, unfinished_depth=0, aborted_calls=0)


class CatalogCostTests(unittest.TestCase):
    def setUp(self):
        self.rows = [publication('early', 1, 1, 60, .06), publication('early', 2, 2, 100, .1),
                     publication('late', 3, 2, 200, .4), publication('late', 4, 2, 200, .4)]
        self.data = dict(native_profiles=self.rows, write_start_clock=dict(epoch=1),
                         status='error', error='drain timeout')

    def test_weighted_ratios_and_matched_size(self):
        result = probe.analyze(self.data)
        self.assertEqual(result['error'], 'drain timeout')
        early = result['windows']['early']
        self.assertAlmostEqual(early['loads_per_tx'], 16 / 3)
        self.assertEqual(early['entries_per_load'], 10)
        self.assertEqual(early['loads_equal_four_per_tx_plus_two'], 2)
        self.assertEqual(list(result['matched_by_source_tx_count']), [2])
        self.assertEqual(result['matched_by_source_tx_count'][2]['early']['transactions'], 2)
        self.assertEqual(result['windows']['late']['wall_ms_per_tx']['native_table_lock'], .5)
        delta = result['catalog_cpu_delta_ms_per_tx']
        self.assertAlmostEqual(delta['entries_per_load'], 50)
        self.assertAlmostEqual(delta['cpu_per_entry'], 100)
        self.assertAlmostEqual(sum(delta.values()), 200 - 160 / 3)

    def test_incomplete_and_repeated_publications(self):
        self.rows[0]['aborted_calls'] = 1
        with self.assertRaises(ValueError):
            probe.analyze(self.data)
        self.rows[0]['aborted_calls'] = 0
        self.rows.append(self.rows[0])
        with self.assertRaises(ValueError):
            probe.analyze(self.data)

    def test_missing_window_and_duplicate_stage(self):
        self.rows[0]['completed_epoch'] = 0
        with self.assertRaises(ValueError):
            probe.analyze(self.data)
        self.rows[0]['completed_epoch'] = 10
        self.rows[0]['stages'].append(self.rows[0]['stages'][0])
        with self.assertRaises(ValueError):
            probe.analyze(self.data)
