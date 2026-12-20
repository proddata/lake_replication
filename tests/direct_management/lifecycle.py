#!/usr/bin/env python3
"""Run against a fresh, disposable, local PostgreSQL 18 Docker container only."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'push_capture'))
from session import Session


def check(name, actual, expected):
    if actual != expected:
        raise RuntimeError(f'{name} expected {expected!r}, observed {actual!r}')
    print('PASS', name, flush=True)


def run(container):
    def args(role):
        return ['docker', 'exec', '-i', container, 'psql', '-XqAt', '-v', 'ON_ERROR_STOP=1',
                '-v', 'VERBOSITY=verbose', '-d', 'postgres', '-U', role]

    def reject(name, role, sql, state):
        result = subprocess.run(args(role), input="SET statement_timeout='4s';" + sql + ';',
                                text=True, capture_output=True, timeout=10)
        if result.returncode != 3 or f'ERROR:  {state}:' not in result.stderr:
            raise RuntimeError(f'{name} expected {state}, got {result.returncode} {result.stderr}')
        print('PASS', name, flush=True)

    subprocess.run(args('postgres'), input=Path(__file__).with_suffix('.sql').read_text(),
                   text=True, check=True, timeout=10)
    with ThreadPoolExecutor(max_workers=1) as pool, ExitStack() as stack:
        def connect(role):
            session = Session(args(role))
            stack.callback(session.close)
            session.query("SET statement_timeout='15s';SET idle_in_transaction_session_timeout='30s'")
            return session

        admin, manager, a, b = map(connect, ['postgres', 'postgres', 'direct_a', 'direct_b'])
        status = ('SELECT id,generation,l.running,published,replay FROM lifecycle.launch l '
                  'JOIN lifecycle.progress USING(id) ORDER BY id')
        effects = 'SELECT id,boundary FROM lifecycle.effect ORDER BY id,boundary'
        first = "SELECT lifecycle.advance(1,1,101,'0/10','0/10','0/30','0/10')"
        resume = "SELECT lifecycle.advance(1,3,101,'0/30','0/10','0/40','0/40')"
        reject('cross-subscription login denied', 'direct_b', first, '55000')
        reject('worker cannot control lifecycle', 'direct_a', 'SELECT lifecycle.transition(1,1,false)', '42501')
        reject('worker cannot edit progress', 'direct_a', "UPDATE lifecycle.progress SET published='0/90'", '42501')
        writer_pid = int(a.query('SELECT pg_backend_pid()')[0])
        stop_pid = int(manager.query('SELECT pg_backend_pid()')[0])
        a.query('BEGIN;' + first)
        stopping = pool.submit(manager.query, 'SELECT lifecycle.transition(1,1,false)')
        deadline = time.monotonic() + 5
        while admin.query(f'SELECT {writer_pid}=ANY(pg_blocking_pids({stop_pid}))') != ['t']:
            if stopping.done() or time.monotonic() >= deadline:
                raise RuntimeError('stop failed to wait for publisher')
            time.sleep(.02)
        print('PASS stop waits on the exact publishing backend', flush=True)
        check('in-flight effects invisible', admin.query(effects), [])
        b.query("SELECT lifecycle.advance(2,1,102,'0/20','0/20','0/50','0/50')")
        check('independent stream remains writable', admin.query(effects), ['2|0/50'])
        a.query('COMMIT')
        check('stop fences generation', stopping.result(timeout=10), ['2'])
        check('stop preserves pinned floor', admin.query(status), ['1|2|f|0/30|0/10', '2|1|t|0/50|0/50'])
        reject('stopped worker denied', 'direct_a', resume, '55000')
        reject('stale restart denied', 'postgres', 'SELECT lifecycle.transition(1,1,true)', '55000')
        check('restart increments generation', manager.query('BEGIN;SELECT lifecycle.transition(1,2,true)'), ['3'])
        reject('locked service fails fast', 'direct_a', resume, '55P03')
        manager.query('COMMIT')
        reject('old generation denied', 'direct_a', resume.replace('1,3,101', '1,1,101'), '55000')
        reject('wrong stream denied', 'direct_a', resume.replace('101', '102'), '55000')
        reject('invalid replay floor denied', 'direct_a', resume.replace("'0/40')", "'0/41')"), '23514')
        a.query('BEGIN;' + resume + ';ROLLBACK')
        check('aborted effect absent', admin.query(effects), ['1|0/30', '2|0/50'])
        a.query("SELECT lifecycle.advance(1,3,101,'0/30','0/10','0/30','0/30')")
        reject('stale replay floor denied', 'direct_a', resume, '40001')
        a.query(resume.replace('0/10', '0/30'))
        check('new generation advances both positions', admin.query(status),
              ['1|3|t|0/40|0/40', '2|1|t|0/50|0/50'])
        check('no stale or floor-only effects', admin.query(effects), ['1|0/30', '1|0/40', '2|0/50'])


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('container', help='new throwaway cluster with local socket trust')
    run(parser.parse_args().container)
