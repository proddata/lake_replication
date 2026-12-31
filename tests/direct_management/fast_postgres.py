#!/usr/bin/env python3
"""Run small direct management fixtures on a new socket-only PostgreSQL 18 primary."""
import argparse
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
FIXTURES = ('admin_capacity', 'shared_role_preflight', 'snapshot_preflight', 'snapshot_exporter', 'snapshot_chunks', 'snapshot_keeper',
            'snapshot_copier_claim', 'snapshot_page_coverage', 'snapshot_keeper_admission',
            'snapshot_activation', 'snapshot_reservation', 'schema_boundary', 'monitor', 'schema_status',
            'stream_configuration', 'stream_publication', 'spill_cleanup')


def run(fixtures):
    pg_config = os.environ.get('PG_CONFIG', 'pg_config')
    bindir = Path(subprocess.check_output([pg_config, '--bindir'], text=True).strip()).resolve()
    for name in ('postgres', 'initdb', 'pg_ctl', 'psql', 'createdb'):
        if not (bindir / name).is_file():
            raise RuntimeError(f'{bindir / name} is missing. Select a full PostgreSQL 18 installation with PG_CONFIG')
    version = subprocess.check_output([bindir / 'postgres', '--version'], text=True).strip()
    if not version.startswith('postgres (PostgreSQL) 18.'):
        raise RuntimeError('expected PostgreSQL 18, found ' + version)
    print(f'{version} at {bindir}', flush=True)
    env = {key: value for key, value in os.environ.items() if not key.startswith('PG')}
    env['PATH'] = str(bindir) + os.pathsep + env['PATH']
    env['LC_ALL'] = 'C'
    # A short private path also fits the Unix socket length limit on macOS.
    root = Path(tempfile.mkdtemp(prefix='lake-fx-', dir='/tmp')).resolve()
    data, log = root / 'data', root / 'postgres.log'
    ctl = [bindir / 'pg_ctl', '-D', data, '-w', '-t', '15']
    try:
        subprocess.run([bindir / 'initdb', '-D', data, '--username=postgres', '--no-locale',
                        '-E', 'UTF8', '--auth-local=trust', '--auth-host=reject'],
                       check=True, env=env, stdout=subprocess.DEVNULL)
        with (data / 'postgresql.conf').open('a') as config:
            config.write(f"""
listen_addresses = ''
unix_socket_directories = '{root}'
wal_level = logical
max_replication_slots = 12
max_wal_senders = 12
""")
        subprocess.run([*ctl, '-l', log, 'start'], check=True, env=env)
        for index, name in enumerate(fixtures):
            database = f'fixture_{index}'
            print(f'Running {name}', flush=True)
            subprocess.run([bindir / 'createdb', '-h', root, '-U', 'postgres', database],
                           check=True, env=env, timeout=15)
            connection = f'host={root} user=postgres dbname={database}'
            subprocess.run([sys.executable, HERE / f'native_{name}.py', connection],
                           check=True, env=env, timeout=60)
            if name == 'snapshot_reservation':
                # Only this runner can restart its own private primary. The
                # standalone fixture never restarts a caller-supplied server.
                from native_snapshot_reservation import exercise_keeper

                def restart():
                    subprocess.run([*ctl, '-l', log, '-m', 'fast', 'restart'], check=True, env=env)

                psql = [str(bindir / 'psql'), '-XAtqw', '-v', 'ON_ERROR_STOP=1', '--dbname']
                subprocess.run([*psql, connection, '-c',
                                'UPDATE lake_replication.native_registration SET generation=1'],
                               env=env, check=True)
                # Persistent psql sessions inherit the process environment.
                with patch.dict(os.environ, env, clear=True):
                    exercise_keeper(psql + [connection + ' replication=false'],
                                    psql + [connection + ' replication=database application_name=lake_direct_snapshot_owner'],
                                    'restart', restart)
    except BaseException:
        if log.exists():
            print(log.read_text()[-2000:], file=sys.stderr)
        raise
    finally:
        if (data / 'postmaster.pid').exists():
            subprocess.run([*ctl, '-m', 'fast', 'stop'], check=True, env=env)
        shutil.rmtree(root)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('fixtures', nargs='*', help='optional subset of ' + ', '.join(FIXTURES))
    args = parser.parse_args()
    for name in args.fixtures:
        if name not in FIXTURES:
            parser.error('unknown fixture: ' + name)
    run(args.fixtures or FIXTURES)
