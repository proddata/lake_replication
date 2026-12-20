#!/usr/bin/env python3
"""Render the ordered writer template into the managed extension SQL."""
from pathlib import Path
import re
import sys

source = Path(sys.argv[1]).read_text()
source = source.split('BEGIN;\n', 1)[1].rsplit('COMMIT;', 1)[0]
source = re.sub(r'\blake_direct\b', '__control__', source)
source = source.replace('pg_catalog,__control__ AS', 'pg_catalog,__control__,pg_temp AS')
source = source.replace('CREATE FUNCTION __control__.bootstrap(', 'CREATE FUNCTION __control__.bootstrap_internal(')
source = source.replace("USING iceberg',p_target_schema", "USING iceberg WITH (catalog=''postgres'')',p_target_schema")
start = source.index('CREATE FUNCTION __control__.publish(')
end = source.index('CREATE FUNCTION __control__.finish_large(', start)
source = source[:start] + source[end:]
writer = Path(sys.argv[2]).with_name('native-publication.sql').read_text()
control = Path(sys.argv[2]).read_text()
assert control.startswith('BEGIN;\n') and control.rstrip().endswith('COMMIT;')
print(control.removesuffix('COMMIT;\n'))
print(Path(sys.argv[2]).with_name('native-snapshot.sql').read_text())
print(r"""
CREATE FUNCTION lake_replication.install_native_control(p_subscription bigint)
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $installer$
DECLARE
    scope text := 'lake_direct_' || p_subscription;
    worker name;
BEGIN
    SELECT r.rolname INTO STRICT worker FROM lake_replication.native_registration n
    JOIN pg_roles r ON r.oid=n.worker_oid WHERE n.subscription_id=p_subscription;
    EXECUTE replace(replace($template$
""" + source + writer + r"""
CREATE FUNCTION __control__.bootstrap(name,name,name,pg_lsn,text,text,bigint,bigint,bigint,bigint)
RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $bootstrap$
DECLARE
    copied bigint;
BEGIN
    PERFORM lake_replication.assert_native_worker(__subscription__,
        current_setting('lake_replication.native_generation',true)::bigint);
    PERFORM FROM lake_replication.native_registration WHERE subscription_id=__subscription__
        AND slot_name=$1 AND publication=$2 AND target_schema=$3;
    IF NOT FOUND THEN RAISE EXCEPTION 'native bootstrap identity mismatch'; END IF;
    PERFORM FROM lake_replication.native_snapshot_reservations r
    JOIN pg_stat_activity a ON (a.pid,a.backend_start)=(r.backend_pid,r.backend_started_at)
    WHERE r.subscription_id=__subscription__ AND r.backend_pid=pg_backend_pid()
      AND r.generation=current_setting('lake_replication.native_generation',true)::bigint
      AND r.source_tables=ARRAY(SELECT pr.prrelid FROM pg_publication_rel pr
                                JOIN pg_publication p ON p.oid=pr.prpubid
                                WHERE p.pubname=$2 ORDER BY pr.prrelid);
    IF NOT FOUND THEN RAISE EXCEPTION 'native bootstrap requires its own snapshot reservation' USING ERRCODE='42501'; END IF;
    copied := __control__.bootstrap_internal($1,$2,$3,$4,$5,$6,$7,$8,$9,$10);
    PERFORM lake_replication.bind_native_targets(__subscription__,
        ARRAY(SELECT destination_relation::oid FROM __control__.mapping ORDER BY destination_relation::oid));
    UPDATE __control__.stream SET replay_lsn=published_lsn;
    DELETE FROM lake_replication.native_snapshot_reservations WHERE subscription_id=__subscription__;
    RETURN copied;
END $bootstrap$;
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
    EXECUTE format('GRANT EXECUTE ON FUNCTION lake_replication.reserve_native_snapshot(bigint,bigint,integer,oid[]) TO %I', worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION lake_replication.sample_native_worker(bigint,bigint,bigint,bigint,bigint) TO %I', worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION lake_replication.report_native_buffer_limit(bigint,bigint) TO %I', worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION lake_replication.report_native_retry_exhausted(bigint,bigint) TO %I', worker);
    EXECUTE format('GRANT SELECT ON ALL TABLES IN SCHEMA %I TO %I', scope, worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION %1$I.bootstrap(name,name,name,pg_lsn,text,text,bigint,bigint,bigint,bigint), %1$I.publish(pg_lsn,pg_lsn,pg_lsn,jsonb,bigint), %1$I.shape(regclass), %1$I.descriptor(regclass) TO %2$I', scope, worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system(), pg_catalog.pg_control_checkpoint() TO %I', worker);
    EXECUTE format('GRANT SET ON PARAMETER client_connection_check_interval TO %I', worker);
END $installer$;
REVOKE ALL ON FUNCTION lake_replication.install_native_control(bigint) FROM PUBLIC;
""")
print(Path(sys.argv[2]).with_name('native-status.sql').read_text())
