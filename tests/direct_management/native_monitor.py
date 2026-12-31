"""Exercise the packaged monitor with real status views and a disposable pgoutput slot."""
import json
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
EXT = ROOT / 'extensions/lake_replication'


def exercise(connection):
    def sql(statement, *, error=None):
        result = subprocess.run(['psql', '-XAtq', '-v', 'ON_ERROR_STOP=1', '-v', 'VERBOSITY=verbose',
                                 '--dbname', connection], input=statement, text=True, capture_output=True)
        if error:
            assert result.returncode != 0 and error in result.stderr, result
        else:
            assert result.returncode == 0, result
        return result.stdout.strip()

    # This runner always passes its private keyword/value connection.
    settings = dict(item.split('=', 1) for item in connection.split())
    env = dict(os.environ, PGHOST=settings['host'], PGDATABASE=settings['dbname'], PGUSER='monitor_fixture')

    def check(status, code, *args):
        result = subprocess.run([sys.executable, ROOT / 'deploy/install/check-native.py', *args],
                                capture_output=True, text=True, env=env)
        assert result.returncode == code, result
        assert 'secret' not in result.stdout and not result.stderr, result
        report = json.loads(result.stdout)
        assert report['status'] == status, report
        return report

    setup = """
        CREATE SCHEMA lake_replication;
        SET search_path=lake_replication,pg_catalog;
        DO $$ BEGIN
            IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='lake_replication_admin') THEN
                CREATE ROLE lake_replication_admin;
            END IF;
        END $$;
        CREATE ROLE monitor_fixture LOGIN;
        CREATE ROLE monitor_spill_worker;
        GRANT USAGE ON SCHEMA lake_replication TO lake_replication_admin;
        GRANT USAGE ON SCHEMA lake_replication TO monitor_spill_worker;
        CREATE TABLE source_connections (subscription_id bigint PRIMARY KEY, source_user text);
        CREATE TABLE subscriptions (subscription_id bigint PRIMARY KEY, subscription_name text);
        CREATE TABLE worker_launch_config (subscription_id bigint PRIMARY KEY, native_failure text);
        CREATE TABLE service_status (subscription_id bigint PRIMARY KEY, state text, supervisor_pid bigint,
           total_failures bigint, consecutive_failures bigint, last_error text, next_retry_at timestamptz,
           desired_state text, started_at timestamptz DEFAULT now(), heartbeat_at timestamptz DEFAULT now());
        CREATE TABLE native_registration (subscription_id bigint PRIMARY KEY, slot_name name, slot_state text,
           running boolean, publication_strategy text, generation bigint, control_namespace oid,
           database_oid oid, cdc_buffer_bytes int, wal_warning_bytes bigint, wal_critical_bytes bigint, snapshot_mode text DEFAULT 'bounded',
           schema_evolution text DEFAULT 'strict');
        CREATE TABLE native_resource_limits (reserved_subscriptions int, max_running_subscriptions int,
           reserved_cdc_buffer_bytes bigint, max_total_cdc_buffer_bytes bigint);
        INSERT INTO native_resource_limits VALUES (0,NULL,0,NULL);
        INSERT INTO subscriptions VALUES (1,'demo');
        INSERT INTO worker_launch_config VALUES (1,NULL);
        INSERT INTO service_status (subscription_id,state,last_error) VALUES (1,'stopped','secret');
        INSERT INTO native_registration
           SELECT 1,'monitor_fixture_slot','ready',false,'ordered',1,NULL,oid,100,NULL,NULL
           FROM pg_database WHERE datname=current_database();
        CREATE FUNCTION native_control_admitted(bigint,bigint) RETURNS boolean LANGUAGE sql AS $$
            SELECT session_user='monitor_spill_worker' AND EXISTS (
                SELECT FROM lake_replication.native_registration
                WHERE subscription_id=$1 AND generation=$2 AND running
            )
        $$;
    """
    # Replace only the C sampler. Use the real snapshot accounting and status SQL.
    filesystem = (EXT / 'native-filesystem.sql').read_text()
    begin = filesystem.index(" AS 'MODULE_PATHNAME'")
    end = filesystem.index('REVOKE ALL ON FUNCTION', begin)
    filesystem = filesystem[:begin] + """
        LANGUAGE sql VOLATILE AS 'SELECT 100::bigint,90::bigint,true';
    """ + filesystem[end:]
    sql('\n'.join([setup, (EXT / 'native-snapshot.sql').read_text(), filesystem,
                   (EXT / 'native-status.sql').read_text()]))
    check('unknown', 3)
    assert sql("SELECT schema_evolution FROM lake_replication.native_subscription_status") == 'strict'
    sql('GRANT lake_replication_admin TO monitor_fixture; SELECT lake_replication.set_native_filesystem_limits(10,15);')
    assert sql("SELECT has_table_privilege('monitor_fixture', 'lake_replication.native_snapshot_keepers', 'SELECT')") == 'f'
    check('critical', 2)
    sql("SELECT pg_create_logical_replication_slot('monitor_fixture_slot','pgoutput')")
    try:
        position = "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='monitor_fixture_slot'"
        before = sql(position)
        report = check('warning', 1)
        assert report['wal']['stopped_native_slots'] == 1, report
        check('critical', 2, '--expect', 'demo')

        def keeper(state, waiting=False):
            sub, = check('unknown', 3)['subscriptions']
            assert sub['snapshot_keeper_state'] == state, sub
            assert sub['snapshot_cleanup_waiting'] is waiting, sub
            return sub['snapshot_keeper_age_seconds']

        sql("""
            UPDATE lake_replication.service_status SET state='running';
            UPDATE lake_replication.native_registration SET running=true;
            INSERT INTO lake_replication.native_snapshot_reservations (
                subscription_id,generation,database_oid,backend_pid,backend_started_at,guard_pid,
                guard_started_at,guard_virtual_transaction,exporter_pid,exporter_started_at,
                source_tables,estimated_copy_bytes)
            SELECT subscription_id,generation,database_oid,1001,now()-interval '1 hour',1002,
                   now(),'secret guard transaction',1003,now(),ARRAY[1::oid],1
            FROM lake_replication.native_registration;
            INSERT INTO lake_replication.native_snapshot_keepers (subscription_id,attempt_id,generation,slot_name,admitted_at)
            SELECT r.subscription_id,r.attempt_id,r.generation,n.slot_name,now()-interval '3 minutes'
            FROM lake_replication.native_snapshot_reservations r
            JOIN lake_replication.native_registration n USING (subscription_id);
        """)
        assert 180 <= keeper('admitted') < 300
        sql("""UPDATE lake_replication.native_snapshot_keepers SET snapshot_name='secret snapshot',
               consistent_lsn='0/1',exporter_virtual_transaction='secret exporter transaction'""")
        assert keeper('copying') >= 180
        sql("UPDATE lake_replication.native_snapshot_keepers SET invalidation_reason='secret reason'")
        assert keeper('cleanup_waiting', True) >= 180
        sql("UPDATE lake_replication.native_snapshot_keepers SET invalidation_reason=NULL,activated=true")
        assert keeper('cleanup_waiting', True) >= 180
        sql("""
            DELETE FROM lake_replication.native_snapshot_reservations;
            UPDATE lake_replication.native_snapshot_keepers SET released_at=now()-interval '1 minute';
        """)
        assert keeper('dispatch_pending') >= 60
        sql('UPDATE lake_replication.native_snapshot_keepers SET dispatch_verified_at=now()')
        assert keeper(None) is None

        spill_sampler = 'lake_replication.sample_native_spill'
        spill_signature = spill_sampler + '(bigint,bigint,bigint,bigint,jsonb)'
        call = f'SELECT {spill_sampler}(1,1,1000,1001,'
        sample = dict(device=18446744073709551615, charged_bytes=7, abandoned_bytes=5, reservations=2,
                      filesystem_charged_bytes=9, filesystem_abandoned_bytes=6, filesystem_limit_bytes=100,
                      subscription_limit_bytes=50, available_bytes=120, available_inodes=42, min_free_bytes=15,
                      extent_bytes=4)

        def report_spill(value=sample, prefix=call, error=None):
            payload = 'NULL' if value is None else f"'{json.dumps(value)}'::jsonb"
            return sql(f'SET SESSION AUTHORIZATION monitor_spill_worker; {prefix}{payload});', error=error)

        def spill_status():
            sub, = check('unknown', 3)['subscriptions']
            return sub

        assert spill_status()['streaming_enabled'] is False
        sql("""
            CREATE SCHEMA lake_direct_1;
            CREATE FUNCTION lake_direct_1.stream_settings() RETURNS jsonb LANGUAGE sql
                AS $$ SELECT '{}'::jsonb $$;
            UPDATE lake_replication.native_registration SET control_namespace='lake_direct_1'::regnamespace;
        """)
        configured = spill_status()
        assert configured['streaming_enabled'] is True and configured['spill_sample_state'] == 'unavailable', configured

        streaming_enabled = 'SELECT streaming_enabled FROM lake_replication.native_subscription_status;'
        wrong_owner = 'ALTER FUNCTION lake_direct_1.stream_settings() OWNER TO monitor_spill_worker;'
        assert sql('BEGIN; ' + wrong_owner + streaming_enabled + 'ROLLBACK;') == 'f'
        assert sql('BEGIN; ALTER SCHEMA lake_direct_1 OWNER TO monitor_spill_worker; '
                   + wrong_owner + streaming_enabled + 'ROLLBACK;') == 'f'
        sql('DROP FUNCTION lake_direct_1.stream_settings();')
        assert spill_status()['streaming_enabled'] is False

        report_spill(error='42501: permission denied')
        sql(f"""
            GRANT EXECUTE ON FUNCTION {spill_signature},
                lake_replication.sample_native_worker(bigint,bigint,bigint,bigint,bigint) TO monitor_spill_worker;
            UPDATE lake_replication.service_status SET desired_state='running', supervisor_pid=1000;
        """)
        report_spill()
        assert spill_status()['spill_sample_state'] == 'unavailable'
        sql(f"""
            SET SESSION AUTHORIZATION monitor_spill_worker;
            WITH worker AS MATERIALIZED (SELECT lake_replication.sample_native_worker(1,1,1000,1001,1))
            {call}'{json.dumps(sample)}'::jsonb) FROM worker;
        """)
        current = spill_status()
        assert current['streaming_enabled'] is True and current['spill_sample_state'] == 'current', current
        assert current['spill_sample_at'], current
        assert {key: current['spill_' + key] for key in sample} == sample, current

        invalid_samples = [[], {}, dict(sample, secret=1), dict(sample, device=-1), dict(sample, device='1'),
                           dict(sample, device=True), dict(sample, device=None), dict(sample, device=1.5),
                           dict(sample, device=18446744073709551616)]
        for invalid in invalid_samples:
            report_spill(invalid, error='22023: invalid native spill sample')
        for stale_call in [call.replace('(1,1,', '(1,2,'), call.replace('1000', '1010'), call.replace('1001', '1011')]:
            report_spill(None, prefix=stale_call)
        sql(f'GRANT EXECUTE ON FUNCTION {spill_signature} TO monitor_fixture;')
        sql('SET SESSION AUTHORIZATION monitor_fixture; ' + call + 'NULL);')
        assert spill_status()['spill_sample_at'] == current['spill_sample_at']

        for change, restore in [
            ('UPDATE lake_replication.native_registration SET generation=2',
             'UPDATE lake_replication.native_registration SET generation=1'),
            ('UPDATE lake_replication.service_status SET supervisor_pid=2000',
             'UPDATE lake_replication.service_status SET supervisor_pid=1000'),
            ('UPDATE lake_replication.service_status SET native_sample_pid=2001',
             'UPDATE lake_replication.service_status SET native_sample_pid=1001'),
            ('UPDATE lake_replication.service_status SET heartbeat_at=clock_timestamp()',
             'UPDATE lake_replication.service_status SET heartbeat_at=native_sample_at'),
            ("UPDATE lake_replication.service_status SET state='backoff'",
             "UPDATE lake_replication.service_status SET state='running'"),
            ("UPDATE lake_replication.service_status SET native_spill_sample_at=now()-interval '31 seconds'", None),
        ]:
            sql(change)
            stale = spill_status()
            assert stale['streaming_enabled'] is True and stale['spill_sample_state'] == 'stale', stale
            assert stale['spill_sample_at'] and all(stale['spill_' + key] is None for key in sample), stale
            if restore:
                sql(restore)

        report_spill(None)
        reset = spill_status()
        assert reset['streaming_enabled'] is False and reset['spill_sample_state'] == 'unavailable', reset
        assert reset['spill_sample_at'] is None and all(reset['spill_' + key] is None for key in sample), reset

        sql('SELECT lake_replication.set_native_filesystem_limits(10,100)')
        report = check('critical', 2)
        assert any(i['scope'] == 'wal' for i in report['issues']), report
        assert before and sql(position) == before
    finally:
        sql("SELECT pg_drop_replication_slot('monitor_fixture_slot')")
    print('Monitor permissions, keeper recovery, spill freshness, WAL pressure and unchanged feedback passed')


if __name__ == '__main__':
    exercise(sys.argv[1])
