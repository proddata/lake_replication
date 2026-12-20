"""Differential current-state checks against ordered replay on unique keyed heaps."""
import hashlib
import importlib.util
import json
from pathlib import Path
import random
import unittest

PATH = Path(__file__).resolve().parents[2] / 'experiments/wal_direct/consolidation/net_changes.py'
spec = importlib.util.spec_from_file_location('net_changes', PATH)
net = importlib.util.module_from_spec(spec)
spec.loader.exec_module(net)


def change(operation, key=1, value='v', relation=1):
    row = dict(operation=operation, remote_relation_id=relation, relation_schema_version=1)
    if operation != 'insert':
        row['old_tuple'] = {'id': str(key)}
    if operation != 'delete':
        row['new_tuple'] = {'id': str(key), 'note': value}
    return row


def batch(*groups):
    return dict(previous=10, transactions=[dict(commit=11 + 2*i, end=12 + 2*i, changes=rows)
                                           for i, rows in enumerate(groups)])


def replay(state, source):
    state = state.copy()
    for tx in source['transactions']:
        for row in tx['changes']:
            key = row['remote_relation_id'], (row.get('old_tuple') or row['new_tuple'])['id']
            op = row['operation']
            if (key in state) == (op == 'insert'):
                raise ValueError('unexpected initial state')
            if op == 'delete':
                del state[key]
            else:
                state[key] = row['new_tuple']['note']
    return state


class ConsolidationTests(unittest.TestCase):
    def compare(self, initial, source):
        raw = json.dumps(source).encode()
        output = net.plan(raw)
        reduced = output['atomic_batch']
        self.assertEqual(output['source_sha256'], hashlib.sha256(raw).hexdigest())
        self.assertEqual(source['previous'], reduced['previous'])
        self.assertEqual([(t['commit'], t['end']) for t in source['transactions']],
                         [(t['commit'], t['end']) for t in reduced['transactions']])
        self.assertEqual(replay(initial, source), replay(initial, reduced))
        for guard in output['required_initial_counts']:
            self.assertEqual(guard['initial_count'], (guard['relation'], guard['id']) in initial)
        return output

    def test_interleaved_tables_preserve_survivor_order_and_nulls(self):
        source = batch([change('insert'), change('update', relation=2)],
                       [change('update', 2), change('delete', relation=2), change('update', 1, None)])
        output = self.compare({(2, '1'): 'a', (1, '2'): None}, source)
        first, last = output['atomic_batch']['transactions']
        self.assertEqual(first['changes'], [])
        self.assertEqual(last['changes'], [change('update', 2), change('delete', relation=2),
                                           change('insert', 1, None)])

    def test_cancellation_keeps_precondition_and_original_receipt(self):
        output = self.compare({}, batch([change('insert')], [change('delete')]))
        other = self.compare({}, batch([change('insert', value='other')], [change('delete')]))
        self.assertEqual(output['required_initial_counts'], [dict(relation=1, id='1', initial_count=0)])
        self.assertEqual(output['atomic_batch'], batch([], []))
        self.assertNotEqual(output['source_sha256'], other['source_sha256'])

    def test_steady_mixed_window(self):
        initial = {(r, str(i)): 'seed' for r in (1, 2) for i in range(1, 5)}
        groups = []
        for low in range(5, 133, 4):
            rows = [change('insert', k, 'x' * 256, r) for r in (1, 2) for k in range(low, low + 4)]
            for r in (1, 2):
                rows += [change('update', low - 4, 'u' * 256, r), change('delete', low - 3, relation=r)]
            groups.append(rows)
        result = self.compare(initial, batch(*groups))
        self.assertEqual(result['source_changes'], 384)
        self.assertEqual(sum(len(t['changes']) for t in result['atomic_batch']['transactions']), 198)

    def test_differential_generated_transactions(self):
        rng = random.Random(919)
        keys = [(r, str(k)) for r in (1, 2) for k in range(-10, 11)]
        for _ in range(200):
            initial = {key: 'old' for key in rng.sample(keys, 12)}
            live = set(initial)
            available = keys.copy()
            groups = []
            for _ in range(rng.randint(2, 12)):
                rows = []
                for _ in range(rng.randint(1, 8)):
                    key = rng.choice(available)
                    if key not in live:
                        op = 'insert'
                        live.add(key)
                    elif rng.random() < .25:
                        op = 'delete'
                        available.remove(key)
                    else:
                        op = 'update'
                    rows.append(change(op, key[1], rng.choice([None, 'ü', '', 'next']), key[0]))
                groups.append(rows)
            self.compare(initial, batch(*groups))

    def test_reject_entire_batch_on_unsupported_input(self):
        update = change('update')
        for bad in [dict(update, new_tuple={'id': '1'}), dict(update, new_tuple={'id': '2', 'note': 'v'}),
                    dict(update, operation='truncate'), dict(update, relation_schema_version=2),
                    dict(update, old_tuple={'id': '1', 'note': 'old'}), change('update', '01'),
                    change('update', value={'unchanged_toast': True}), change('insert', relation=3),
                    change('insert', 2**63), change('update', value=chr(0))]:
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                net.plan(json.dumps(batch([update], [bad])).encode())
        for ops in [('insert', 'insert'), ('delete', 'insert'), ('delete', 'update'),
                    ('insert', 'delete', 'insert'), ('update', 'insert')]:
            with self.assertRaises(ValueError):
                net.plan(json.dumps(batch([change(op) for op in ops])).encode())

    def test_bounds_apply_before_reduction(self):
        row = change('update')
        bad_order = batch([row], [row])
        bad_order['transactions'][1]['commit'] = 11
        for source in [bad_order, batch(), batch([]), batch(*([[row]] * 33)), batch([row] * 4097)]:
            with self.assertRaises(ValueError):
                net.plan(json.dumps(source).encode())
        with self.assertRaisesRegex(ValueError, 'batch size'):
            net.plan(b' ' * (net.MAX_BYTES + 1))
        with self.assertRaisesRegex(ValueError, 'duplicate field'):
            net.plan(b'{"a":0,"a":1}')
        self.compare({(1, '1'): None}, batch(*([[row] * 128] * 32)))
