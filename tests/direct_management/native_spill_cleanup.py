"""Check drop queue authorization and retry using the actual spill control SQL."""
from pathlib import Path
import subprocess
import sys


def exercise(connection):
    def sql(statement, error=None):
        result = subprocess.run(['psql', '-XAtq', '-v', 'ON_ERROR_STOP=1', '-v', 'VERBOSITY=verbose',
                                 '--dbname', connection], input=statement, text=True, capture_output=True)
        if error:
            assert result.returncode and error in result.stderr, result
        else:
            assert result.returncode == 0, result.stderr
        return result.stdout.strip()

    control = (Path(__file__).resolve().parents[2] / 'extensions/lake_replication/native-control.sql').read_text()
    spill = control[control.index('CREATE TABLE lake_replication.native_spill_generations'):
                    control.index('CREATE TABLE lake_replication.native_resource_limits')]
    sql("""
        CREATE SCHEMA lake_replication;
        CREATE SCHEMA lake_direct_7;
        DO $$ BEGIN
            IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='lake_replication_admin') THEN
                CREATE ROLE lake_replication_admin;
            END IF;
        END $$;
        CREATE ROLE spill_fixture;
        CREATE TABLE lake_replication.subscriptions(subscription_id bigint PRIMARY KEY);
        INSERT INTO lake_replication.subscriptions VALUES (7);
        CREATE TABLE lake_replication.native_registration(
            subscription_id bigint PRIMARY KEY, generation bigint, running boolean,
            system_identifier numeric, database_oid oid, timeline bigint, control_namespace oid, slot_state text);
        CREATE FUNCTION lake_replication.assert_native_worker(bigint,bigint) RETURNS void LANGUAGE plpgsql AS $$
        BEGIN
            IF session_user <> 'spill_fixture' THEN RAISE insufficient_privilege; END IF;
        END $$;
        CREATE FUNCTION lake_direct_7.stream_settings() RETURNS jsonb LANGUAGE sql
            AS $$ SELECT '{"root":"/bound"}'::jsonb $$;
        GRANT USAGE ON SCHEMA lake_direct_7,lake_replication TO spill_fixture;
    """ + spill + """
        INSERT INTO lake_replication.native_registration
        SELECT 7,1,true,(pg_control_system()).system_identifier,(SELECT oid FROM pg_database WHERE datname=current_database()),
               (pg_control_checkpoint()).timeline_id,'lake_direct_7'::regnamespace,'ready';
        GRANT EXECUTE ON FUNCTION lake_replication.pin_native_spill_settings(bigint,bigint,jsonb) TO spill_fixture;
    """)
    pin = """SET SESSION AUTHORIZATION spill_fixture;
        SELECT lake_replication.pin_native_spill_settings(7,1,'{"root":"/bound"}');"""
    pending = 'SELECT lake_replication.native_spill_cleanup_pending()'
    claim = 'SELECT generation FROM lake_replication.next_native_spill_cleanup()'
    sql(pin.replace('/bound', '/other'), '42501')
    assert sql(pin) == 't'
    sql('SET SESSION AUTHORIZATION spill_fixture; ' + claim, '42501')
    sql('''CREATE OR REPLACE FUNCTION lake_direct_7.stream_settings() RETURNS jsonb LANGUAGE sql
           AS $$ SELECT '{"root":"/changed"}'::jsonb $$;''')
    sql(pin.replace('/bound', '/changed'), '55000')
    sql('UPDATE lake_replication.native_registration SET generation=2')
    assert sql(pin.replace('7,1', '7,2').replace('/bound', '/changed')) == 't'
    sql('UPDATE lake_replication.native_registration SET running=false')
    assert sql(pending) == 'f'
    drop = 'DELETE FROM lake_replication.native_registration; DELETE FROM lake_replication.subscriptions;'
    sql('BEGIN; ' + drop + ' ROLLBACK;')
    assert sql(pending) == 'f'
    sql(drop)
    assert sql(pending) == 't'
    assert sql('BEGIN; UPDATE lake_replication.native_spill_generations SET timeline=timeline+1; '
               + claim + '; ROLLBACK;') == ''
    assert sql(claim) == '1'
    assert sql(claim) == '2'
    assert sql(claim) == ''
    finish = 'SELECT lake_replication.finish_native_spill_cleanup(7,generation,stream_id) FROM lake_replication.native_spill_generations'
    assert sql(finish.replace('stream_id', 'gen_random_uuid()') + ' WHERE generation=1') == 'f'
    assert sql(finish + ' WHERE generation=1') == 't'
    assert sql(finish + ' WHERE generation=2') == 't'
    assert sql('SELECT generation,obsolete,spill_settings IS NULL,cleanup_pending FROM lake_replication.native_spill_generations') == '2|t|t|f'
    assert sql(pending) == 'f'
    print('Dropped spill authorization, rollback, retry ordering, timeline fence and identity retention passed')


if __name__ == '__main__':
    exercise(sys.argv[1])
