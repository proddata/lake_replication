#!/usr/bin/env python3
"""Offline current-state planner for two frozen (id bigint PRIMARY KEY, note text) mirrors."""
import hashlib
import json
import re
import sys

MAX_BYTES = 8 * 1024 * 1024
MAX_CHANGES = 4096
MAX_COMMITS = 32
RELATIONS = (1, 2)


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def unique_fields(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), 'duplicate field')
    return result


def identity(change):
    require(type(change) is dict, 'expected change object')
    relation = change.get('remote_relation_id')
    version = change.get('relation_schema_version')
    require(type(relation) is int and relation in RELATIONS, 'unknown relation')
    require(type(version) is int and version == 1, 'unknown schema version')
    operation = change.get('operation')
    require(operation in ('insert', 'update', 'delete'), 'unsupported operation')
    fields = {'remote_relation_id', 'relation_schema_version', 'operation'}
    if operation != 'insert':
        old = change.get('old_tuple')
        require(type(old) is dict and old.keys() == {'id'}, 'expected key-only old tuple')
        fields.add('old_tuple')
    if operation != 'delete':
        new = change.get('new_tuple')
        require(type(new) is dict and new.keys() == {'id', 'note'}, 'expected complete new tuple')
        note = new['note']
        require(note is None or (type(note) is str and chr(0) not in note), 'expected nullable text')
        if note is not None:
            note.encode('utf-8')
        fields.add('new_tuple')
    require(change.keys() == fields, 'unexpected change fields')
    key = new['id'] if operation == 'insert' else old['id']
    require(type(key) is str and re.fullmatch(r'0|-?[1-9][0-9]{0,18}', key)
            and -(2**63) <= int(key) < 2**63, 'expected canonical bigint key')
    if operation == 'update':
        require(new['id'] == key, 'key change')
    return relation, key


def plan(raw):
    """Keep original boundaries. Only the complete plan may be applied atomically."""
    require(type(raw) is bytes and 0 < len(raw) <= MAX_BYTES, 'invalid batch size')
    batch = json.loads(raw.decode('utf-8'), object_pairs_hook=unique_fields)
    require(type(batch) is dict and batch.keys() == {'previous', 'transactions'}, 'invalid batch')
    txs = batch['transactions']
    require(type(txs) is list and 0 < len(txs) <= MAX_COMMITS, 'transaction limit')
    end = batch['previous']
    require(type(end) is int and end >= 0, 'invalid starting LSN')
    # Each distinct key has a single live chain. Tombstones forbid key reuse.
    last = {}
    expected = []
    total = 0
    for tx in txs:
        require(type(tx) is dict and tx.keys() == {'commit', 'end', 'changes'}, 'invalid transaction')
        require(type(tx['commit']) is int and type(tx['end']) is int
                and end <= tx['commit'] < tx['end'] < 2**64, 'invalid commit order')
        end = tx['end']
        rows = tx['changes']
        require(type(rows) is list and rows, 'expected nonempty source changes')
        total += len(rows)
        require(total <= MAX_CHANGES, 'change limit')
        for index, change in enumerate(rows):
            key = identity(change)
            op = change['operation']
            if key not in last:
                expected.append(dict(relation=key[0], id=key[1], initial_count=int(op != 'insert')))
            else:
                prior, offset = last[key]
                first = prior[offset]
                require(first is not None and first['operation'] != 'delete' and op != 'insert',
                        'key reuse or invalid mutation chain')
                # Place each surviving operation at its last contributing position.
                prior[offset] = None
                if first['operation'] == 'insert':
                    if op == 'delete':
                        rows[index] = None
                    else:
                        change.pop('old_tuple')
                        change['operation'] = 'insert'
            last[key] = rows, index
    for tx in txs:
        tx['changes'] = [row for row in tx['changes'] if row is not None]
    return dict(source_sha256=hashlib.sha256(raw).hexdigest(), source_changes=total,
                required_initial_counts=expected, atomic_batch=batch)


if __name__ == '__main__':
    try:
        print(json.dumps(plan(sys.stdin.buffer.read(MAX_BYTES + 1)), ensure_ascii=False))
    except (ValueError, RecursionError) as error:
        sys.exit(f'Rejected batch: {error}')
