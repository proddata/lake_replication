#!/usr/bin/env python3
"""Record or compare a stopped PostgreSQL 18 data directory and local object-store tree."""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sys


@contextmanager
def open_regular(path, info):
    if not stat.S_ISREG(info.st_mode):
        raise ValueError('expected regular file')
    # A path replaced after lstat must not redirect the read or block on a FIFO.
    with open(path, 'rb', opener=lambda name, flags: os.open(
            name, flags | os.O_NOFOLLOW | os.O_NONBLOCK)) as source:
        if not os.path.samestat(os.fstat(source.fileno()), info):
            raise ValueError('file changed before read')
        yield source


def fingerprint(root):
    """Use relative paths, numeric ownership, permissions, sizes and file contents."""
    digest = hashlib.sha256()
    count = size = 0

    def visit(path):
        nonlocal count, size
        info = path.lstat()
        relative = str(path.relative_to(root))
        attributes = [relative, info.st_mode, info.st_uid, info.st_gid]
        if stat.S_ISDIR(info.st_mode):
            digest.update(json.dumps(attributes, ensure_ascii=True).encode() + b'\n')
            for child in sorted(path.iterdir(), key=lambda p: os.fsencode(p.name)):
                visit(child)
        elif stat.S_ISREG(info.st_mode):
            content = hashlib.sha256()
            with open_regular(path, info) as source:
                for block in iter(lambda: source.read(1024 * 1024), b''):
                    content.update(block)
            count += 1
            size += info.st_size
            attributes.extend([info.st_size, content.hexdigest()])
            digest.update(json.dumps(attributes, ensure_ascii=True).encode() + b'\n')
        else:
            raise ValueError('unsupported link or special file')
        current = path.lstat()
        if (current.st_ino, current.st_dev, current.st_ctime_ns, current.st_mtime_ns) != (
                info.st_ino, info.st_dev, info.st_ctime_ns, info.st_mtime_ns):
            raise ValueError('tree changed during read')

    visit(root)
    if not count or not size:
        raise ValueError('empty tree')
    return dict(files=count, bytes=size, sha256=digest.hexdigest())


def valid_digest(value):
    return isinstance(value, str) and re.fullmatch('[0-9a-f]{64}', value) is not None


def require_stopped(database):
    try:
        (database / 'postmaster.pid').lstat()
    except FileNotFoundError:
        return
    raise ValueError('expected stopped PostgreSQL')


def capture(database, objects, archive_sha256):
    if not valid_digest(archive_sha256):
        raise ValueError('invalid archive digest')
    for root in (database, objects):
        if not stat.S_ISDIR(root.lstat().st_mode):
            raise ValueError('expected real directories')
    database, objects = database.resolve(strict=True), objects.resolve(strict=True)
    if database.samefile(objects) or objects in database.parents or database in objects.parents:
        raise ValueError('overlapping trees')
    require_stopped(database)
    version = database / 'PG_VERSION'
    with open_regular(version, version.lstat()) as source:
        value = source.read(16)
    if len(value) == 16 or value.strip() != b'18':
        raise ValueError('expected PostgreSQL 18')
    if (not stat.S_ISDIR((database / 'global').lstat().st_mode)
            or not stat.S_ISREG((database / 'global/pg_control').lstat().st_mode)
            or not stat.S_ISDIR((database / 'pg_wal').lstat().st_mode)):
        raise ValueError('incomplete PostgreSQL directory')
    result = dict(format='lake-cold-restore-v1', archive_sha256=archive_sha256,
                  database=fingerprint(database), objects=fingerprint(objects))
    require_stopped(database)
    return result


def unique_fields(items):
    result = dict(items)
    if len(result) != len(items):
        raise ValueError('duplicate field')
    return result


def read_manifest(data):
    if len(data) > 8192:
        raise ValueError('oversized manifest')
    expected = json.loads(data.decode('utf-8'), object_pairs_hook=unique_fields)
    if (not isinstance(expected, dict) or set(expected) != {'format', 'archive_sha256', 'database', 'objects'}
            or expected['format'] != 'lake-cold-restore-v1'
            or not valid_digest(expected['archive_sha256'])):
        raise ValueError('invalid manifest')
    for component in ('database', 'objects'):
        tree = expected[component]
        if (not isinstance(tree, dict) or set(tree) != {'files', 'bytes', 'sha256'}
                or not valid_digest(tree['sha256'])
                or any(type(tree[key]) is not int or tree[key] <= 0 for key in ('bytes', 'files'))):
            raise ValueError('invalid tree')
    return expected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('capture', 'verify'),
                        help='capture writes JSON to stdout, verify reads trusted JSON from stdin')
    parser.add_argument('--database', required=True, type=Path)
    parser.add_argument('--objects', required=True, type=Path)
    parser.add_argument('--archive-sha256', required=True)
    args = parser.parse_args()
    try:
        if args.action == 'verify':
            expected = read_manifest(sys.stdin.buffer.read(8193))
        actual = capture(args.database, args.objects, args.archive_sha256)
        if args.action == 'capture':
            result = actual
        else:
            different = [key for key, value in actual.items() if expected.get(key) != value]
            if different:
                print(json.dumps(dict(status='mismatch', components=different)))
                return 2
            result = dict(status='matched')
    except (OSError, ValueError, RecursionError, RuntimeError):
        print(json.dumps(dict(status='unknown', error='check offline trees, permissions and manifest')),
              file=sys.stderr)
        return 3
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == '__main__':
    sys.exit(main())
