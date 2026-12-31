"""Check the packaged capacity report on the private fast_postgres cluster."""
from contextlib import closing
from pathlib import Path
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'push_capture'))
from session import Session

SCRIPT = Path(__file__).resolve().parents[2] / 'deploy/install/managed-admin-check.sql'


def exercise(connection):
    if not __debug__:
        raise RuntimeError('capacity fixture requires assertions')
    command = ['psql', '-XAtqw', '-v', 'ON_ERROR_STOP=1', '--dbname']
    with closing(Session(command + [connection])) as owner:
        owner.query('CREATE ROLE capacity_fixture LOGIN NOSUPERUSER')
        slots, senders = map(int, owner.query("""SELECT current_setting('max_replication_slots')::int
            - (SELECT count(*) FROM pg_replication_slots), current_setting('max_wal_senders')::int
            - (SELECT count(*) FROM pg_stat_replication)""")[0].split('|'))
        assert slots > 1 and senders > 1
        limit, = owner.query('SHOW max_slot_wal_keep_size')

        def check(expected, *options):
            args = [item for option in options for item in ('-v', option)]
            result = subprocess.run(command + [connection + ' user=capacity_fixture', *args, '-f', SCRIPT],
                                    capture_output=True, text=True, timeout=10)
            # This cluster deliberately lacks provider extensions and grants.
            assert result.returncode == 3 and 'managed administrator prerequisites failed' in result.stderr, result
            report = dict(line.split('|', 2)[:2] for line in result.stdout.splitlines() if '|' in line)
            assert report['direct_admin_login'] == 'pass'
            if limit == '-1':
                assert report['slot_wal_retention'] == 'warning'
                assert 'max_slot_wal_keep_size=-1' in result.stdout
            else:
                assert 'slot_wal_retention' not in report
            assert (report['slot_capacity'], report['sender_capacity']) == expected, report

        check(('unverified', 'unverified'))
        check(('fail', 'fail'), 'required_slots=0', 'required_senders=-1')
        full = (f'required_slots={slots}', f'required_senders={senders}')
        check(('pass', 'pass'), *full)
        with closing(Session(command + [connection + ' replication=database'])) as sender:
            assert sender.query('SELECT 1') == ['1']
            check(('pass', 'fail'), *full)
            owner.query("SELECT pg_create_physical_replication_slot('capacity_fixture', false, true)")
            check(('fail', 'fail'), *full)
            check(('pass', 'pass'), f'required_slots={slots-1}', f'required_senders={senders-1}')
        owner.query('DROP ROLE capacity_fixture')
    print('Administrator preflight counted a temporary slot and a live WAL sender')


if __name__ == '__main__':
    exercise(sys.argv[1])
