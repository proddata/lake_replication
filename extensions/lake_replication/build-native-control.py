#!/usr/bin/env python3
"""Render the ordered writer template into the managed extension SQL."""
from pathlib import Path
import re
import sys

KEEPER_WRAPPERS = (
    ('admit_native_snapshot_keeper', 'bigint,bigint,integer,oid,integer,bigint,bigint',
     'TABLE(attempt_id bigint,exporter_slot name)'),
    ('admit_native_snapshot_keepers', 'bigint,bigint,integer,oid[],integer,bigint,bigint',
     'TABLE(attempt_id bigint,exporter_slot name)'),
    ('check_native_snapshot_keeper', 'bigint,bigint,bigint,text,pg_lsn,bigint', 'boolean'),
    ('attach_native_snapshot_copier', 'bigint,bigint,bigint,bigint,integer,timestamptz', 'bigint'),
    ('native_snapshot_verifier_progress', 'bigint,bigint,bigint,oid',
     'TABLE(stage_relation oid,stage_name name,key_column name,snapshot_name text,consistent_lsn pg_lsn,'
     'next_chunk bigint,after_key bigint,row_count integer,terminal boolean,verified boolean)'),
    ('verify_native_snapshot_chunk', 'bigint,bigint,bigint,oid,bigint,bigint,jsonb', 'boolean'),
    ('activate_native_snapshot', 'bigint,bigint,bigint,oid', 'oid'),
    ('native_snapshot_copier_progress', 'bigint,bigint,bigint,bigint,oid',
     'TABLE(stage_relation oid,stage_name name,key_column name,next_chunk bigint,after_key bigint,'
     'complete boolean,snapshot_name text,staged_rows bigint,staged_bytes bigint,max_rows bigint,max_encoded_bytes bigint)'),
    ('stage_native_snapshot_chunk', 'bigint,bigint,bigint,bigint,oid,bigint,bigint,jsonb,boolean', 'boolean'),
)


def resumable_control_sql():
    definitions = ["""
CREATE FUNCTION __control__.keeper_page_size()
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $keeper$
BEGIN
    PERFORM lake_replication.assert_native_worker(__subscription__,
        current_setting('lake_replication.native_generation',true)::bigint);
    RETURN 1024;
END $keeper$;"""]
    signatures = ['__control__.keeper_page_size()']
    for name, arguments, result in KEEPER_WRAPPERS:
        signature = f'__control__.{name}({arguments})'
        positional = ','.join(f'${index}' for index in range(2, len(arguments.split(',')) + 1))
        invoke = 'RETURN QUERY SELECT * FROM' if result.startswith('TABLE(') else 'RETURN'
        definitions.append(f"""
CREATE FUNCTION {signature}
RETURNS {result} LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $keeper$
BEGIN
    IF $1 IS DISTINCT FROM __subscription__::bigint THEN
        RAISE EXCEPTION 'native snapshot subscription mismatch' USING ERRCODE='42501';
    END IF;
    PERFORM lake_replication.assert_native_worker(__subscription__,$2);
    {invoke} lake_replication.{name}(__subscription__::bigint,{positional});
END $keeper$;""")
        signatures.append(signature)
    functions = ',\n    '.join(signatures)
    definitions.append(f"""
REVOKE ALL ON FUNCTION
    {functions} FROM PUBLIC;
GRANT EXECUTE ON FUNCTION
    {functions} TO %I;""")
    return '\n'.join(definitions)


source = Path(sys.argv[1]).read_text()
source = source.split('BEGIN;\n', 1)[1].rsplit('COMMIT;', 1)[0]
source = re.sub(r'\blake_direct\b', '__control__', source)
source = source.replace('pg_catalog AS', 'pg_catalog,pg_temp AS')
source = source.replace('pg_catalog,__control__ AS', 'pg_catalog,__control__,pg_temp AS')
source = source.replace('CREATE FUNCTION __control__.bootstrap(', 'CREATE FUNCTION __control__.bootstrap_internal(')
source = source.replace("USING iceberg',p_target_schema", "USING iceberg WITH (catalog=''postgres'')',p_target_schema")
start = source.index('CREATE FUNCTION __control__.publish(')
end = source.index('-- Imported logical-slot snapshot', start)
source = source[:start] + source[end:]
writer = Path(sys.argv[2]).with_name('native-publication.sql').read_text()
control = Path(sys.argv[2]).read_text()
assert control.startswith('BEGIN;\n') and control.rstrip().endswith('COMMIT;')
shared_roles = Path(sys.argv[2]).with_name('shared-role-preflight.sql').read_text()
if len(sys.argv) == 4:
    # Select the existing-schema checks at build time, never via a session GUC.
    script = Path(sys.argv[3])
    guard, migrations = script.read_text().split('\n', 1)
    preflight = Path(sys.argv[2]).with_name('package-install-preflight.sql').read_text()
    if guard.startswith(r'\echo Use "ALTER EXTENSION lake_replication UPDATE"'):
        marker = 'development_update CONSTANT boolean := false;'
        if (script.name != 'lake_replication--0.1.0-beta.4--0.1.0-beta.5.sql'
                or preflight.count(marker) != 1):
            raise ValueError('expected the beta.4 to beta.5 development update and guard')
        preflight = preflight.replace(marker, marker.replace('false', 'true'))
        # A normal GRANT during ALTER EXTENSION would record the schema's
        # existing operator grants as extension defaults in pg_init_privs.
        # Keep those grants visible to pg_dump across the update.
        grant = 'GRANT USAGE ON SCHEMA lake_replication TO lake_replication_native_operator'
        if control.count(grant + ';') != 1:
            raise ValueError('missing native operator schema grant')
        control = control.replace(grant + ';', f"SELECT lake_replication.migration_grant('{grant}');")
    elif not guard.startswith(r'\echo Use "CREATE EXTENSION lake_replication"'):
        raise ValueError('expected a generated extension script')
    print(guard)
    print(preflight)
    print(shared_roles)
    print(migrations)
else:
    print('BEGIN;')
    print(shared_roles)
print(control.removeprefix('BEGIN;\n').removesuffix('COMMIT;\n'))
print(Path(sys.argv[2]).with_name('native-snapshot.sql').read_text())
print(Path(sys.argv[2]).with_name('native-preflight.sql').read_text())
print(Path(sys.argv[2]).with_name('native-filesystem.sql').read_text())
print(r"""
CREATE FUNCTION lake_replication.install_native_control(p_subscription bigint)
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $installer$
DECLARE
    scope text := 'lake_direct_' || p_subscription;
    worker name;
    snapshot_mode text;
BEGIN
    SELECT r.rolname,n.snapshot_mode INTO STRICT worker,snapshot_mode
    FROM lake_replication.native_registration n
    JOIN pg_roles r ON r.oid=n.worker_oid WHERE n.subscription_id=p_subscription;
    EXECUTE replace(replace($template$
""" + source + writer + r"""
CREATE FUNCTION __control__.publish(pg_lsn,pg_lsn,pg_lsn,jsonb,bigint)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $publish$
BEGIN
    PERFORM lake_replication.assert_native_worker(__subscription__,
        current_setting('lake_replication.native_generation',true)::bigint);
    RETURN __control__.publish_internal($1,$2,$3,$4,$5, (SELECT publication_strategy
        FROM lake_replication.native_registration WHERE subscription_id=__subscription__));
END $publish$;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA __control__ FROM PUBLIC;
$template$, '__control__', scope), '__subscription__', p_subscription::text);
    EXECUTE format('GRANT USAGE ON SCHEMA %I TO %I', scope, worker);
    IF snapshot_mode='resumable' THEN
        EXECUTE format(replace(replace($resumable$
""" + resumable_control_sql() + r"""
$resumable$, '__control__', scope), '__subscription__', p_subscription::text), worker);
    ELSE
        EXECUTE format(replace(replace($bounded$
CREATE FUNCTION __control__.bootstrap(name,name,name,pg_lsn,text,text,bigint,bigint,bigint,bigint)
RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $bootstrap$
DECLARE
    copied bigint;
    generation bigint := current_setting('lake_replication.native_generation',true)::bigint;
    snapshot_attempt bigint;
BEGIN
    PERFORM lake_replication.assert_native_worker(__subscription__,generation);
    PERFORM FROM lake_replication.native_registration WHERE subscription_id=__subscription__
        AND slot_name=$1 AND publication=$2 AND target_schema=$3;
    IF NOT FOUND THEN RAISE EXCEPTION 'native bootstrap identity mismatch'; END IF;
    snapshot_attempt := lake_replication.assert_native_snapshot_reservation(__subscription__,generation,$4);
    copied := __control__.bootstrap_internal($1,$2,$3,$4,$5,$6,$7,$8,$9,$10);
    PERFORM lake_replication.bind_native_targets(__subscription__,
        ARRAY(SELECT destination_relation::oid FROM __control__.mapping ORDER BY destination_relation::oid));
    UPDATE __control__.stream SET replay_lsn=published_lsn;
    PERFORM lake_replication.assert_native_snapshot_reservation(__subscription__,generation,$4);
    DELETE FROM lake_replication.native_snapshot_reservations
    WHERE subscription_id=__subscription__ AND attempt_id=snapshot_attempt;
    IF NOT FOUND THEN RAISE EXCEPTION 'native snapshot reservation changed before activation' USING ERRCODE='55000'; END IF;
    RETURN copied;
END $bootstrap$;
REVOKE ALL ON FUNCTION __control__.bootstrap(name,name,name,pg_lsn,text,text,bigint,bigint,bigint,bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION __control__.bootstrap(name,name,name,pg_lsn,text,text,bigint,bigint,bigint,bigint) TO %1$I;
GRANT EXECUTE ON FUNCTION lake_replication.reserve_native_snapshot(bigint,bigint,integer,oid[],integer) TO %1$I;
$bounded$, '__control__', scope), '__subscription__', p_subscription::text), worker);
    END IF;
    EXECUTE format('GRANT EXECUTE ON FUNCTION lake_replication.pin_native_spill_settings(bigint,bigint,jsonb) TO %I', worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION lake_replication.native_spill_owner(bigint,bigint) TO %I', worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION lake_replication.sample_native_worker(bigint,bigint,bigint,bigint,bigint) TO %I', worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION lake_replication.sample_native_spill(bigint,bigint,bigint,bigint,jsonb) TO %I', worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION lake_replication.report_native_buffer_limit(bigint,bigint) TO %I', worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION lake_replication.report_native_retry_exhausted(bigint,bigint) TO %I', worker);
    EXECUTE format('GRANT SELECT ON %1$I.stream, %1$I.mapping, %1$I.accepted_descriptors, %1$I.snapshot_state, %1$I.snapshot_tables TO %2$I', scope, worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION %1$I.publish(pg_lsn,pg_lsn,pg_lsn,jsonb,bigint), %1$I.shape(regclass), %1$I.descriptor(regclass) TO %2$I', scope, worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system(), pg_catalog.pg_control_checkpoint() TO %I', worker);
    EXECUTE format('GRANT SET ON PARAMETER client_connection_check_interval TO %I', worker);
END $installer$;
REVOKE ALL ON FUNCTION lake_replication.install_native_control(bigint) FROM PUBLIC;
""")
print(Path(sys.argv[2]).with_name('native-status.sql').read_text())
print(Path(sys.argv[2]).with_name('native-stream-configuration.sql').read_text())
print(Path(sys.argv[2]).with_name('native-schema-status.sql').read_text())
print(Path(sys.argv[2]).with_name('native-additive.sql').read_text())
