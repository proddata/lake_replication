#!/usr/bin/env python3
"""Bootstrap and reconcile an isolated native stream namespace."""
import re
import sys

from wal_direct import ROOT
from wal_direct_snapshot import SnapshotProbe


class ScopedSnapshot(SnapshotProbe):
    def exercise(self):
        control = 'lake_direct_snapshot_test'
        self.sql('CREATE TABLE a(id bigint PRIMARY KEY,note text); '
                 'CREATE TABLE b(id bigint PRIMARY KEY,note text); '
                 "INSERT INTO a VALUES (1,'seed'); CREATE PUBLICATION wal_direct_pub FOR TABLE a,b")
        install = (ROOT / 'experiments/wal_direct/install.sql').read_text()
        self.sql(re.sub(r"(?<![a-z_])lake_direct(?![a-z_])", control, install))
        self.sql((ROOT / 'tests/direct_management/bootstrap_claims.sql').read_text())
        self.sql(f"""
            CREATE ROLE snapshot_worker_1 LOGIN NOREPLICATION;
            CREATE ROLE snapshot_worker_2 LOGIN NOREPLICATION;
            CREATE ROLE snapshot_source LOGIN REPLICATION;
            INSERT INTO direct_bootstrap_fixture.claim VALUES
                (1,'iceberg_mirror','wal_direct_slot','wal_direct_pub',1,
                 'snapshot_worker_1'::regrole::oid,true);
            GRANT USAGE ON SCHEMA {control} TO snapshot_worker_1,snapshot_worker_2;
            GRANT SELECT ON {control}.stream, {control}.mapping, {control}.snapshot_tables,
                {control}.snapshot_state, public.a, public.b TO snapshot_worker_1,snapshot_worker_2;
            GRANT SET ON PARAMETER client_connection_check_interval TO snapshot_worker_1,snapshot_worker_2;
            GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system(), pg_catalog.pg_control_checkpoint(),
                {control}.descriptor(regclass), {control}.shape(regclass) TO snapshot_worker_1,snapshot_worker_2;
            ALTER FUNCTION {control}.bootstrap(name,name,name,pg_lsn,text,text,bigint,bigint,bigint,bigint)
                RENAME TO bootstrap_unmanaged;
            ALTER FUNCTION {control}.bootstrap_unmanaged(name,name,name,pg_lsn,text,text,bigint,bigint,bigint,bigint)
                SET search_path=pg_catalog,{control},pg_temp;
            CREATE FUNCTION {control}.bootstrap(name,name,name,pg_lsn,text,text,bigint,bigint,bigint,bigint)
            RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
            BEGIN
                PERFORM direct_bootstrap_fixture.admit(1,
                    CASE session_user WHEN 'snapshot_worker_1' THEN 1 WHEN 'snapshot_worker_2' THEN 2 END,
                    $3,$1,$2);
                RETURN {control}.bootstrap_unmanaged($1,$2,$3,$4,$5,$6,$7,$8,$9,$10);
            END $$;
            REVOKE ALL ON FUNCTION {control}.bootstrap(name,name,name,pg_lsn,text,text,bigint,bigint,bigint,bigint)
                FROM PUBLIC;
            GRANT EXECUTE ON FUNCTION {control}.bootstrap(name,name,name,pg_lsn,text,text,bigint,bigint,bigint,bigint)
                TO snapshot_worker_1,snapshot_worker_2;
        """)
        config = {'LAKE_DIRECT_CONTROL_SCHEMA': control, 'LAKE_DIRECT_USER': 'snapshot_worker_1',
                  'LAKE_DIRECT_SOURCE_USER': 'snapshot_source'}
        self.check('bootstrap sink logins lack replication and superuser attributes', self.value("""
            SELECT count(*) FROM pg_roles WHERE rolname IN ('snapshot_worker_1','snapshot_worker_2')
                AND NOT rolreplication AND NOT rolsuper"""), '2')
        bypass = self.sql(f"""SET SESSION AUTHORIZATION snapshot_worker_1;
            SELECT {control}.bootstrap_unmanaged(NULL::name,NULL::name,NULL::name,NULL::pg_lsn,
                NULL::text,NULL::text,NULL::bigint,NULL::bigint,NULL::bigint,NULL::bigint)""", required=False)
        self.check('worker cannot bypass claim guard', bypass.returncode != 0 and
                   'permission denied for function bootstrap_unmanaged' in bypass.stderr, True)
        missing = self.command(self.initializer(**config, LAKE_DIRECT_SLOT_PROVISIONING='preprovisioned'),
                               required=False)
        self.check('missing controller slot fails closed', missing.returncode != 0 and
                   'controller-provisioned direct slot is missing' in missing.stderr, True)
        self.check('initializer did not create a controller slot', self.value(
            "SELECT count(*) FROM pg_replication_slots WHERE slot_name='wal_direct_slot'"), '0')
        self.sql("SELECT pg_create_logical_replication_slot('wal_direct_slot','pgoutput')")
        config['LAKE_DIRECT_SLOT_PROVISIONING'] = 'preprovisioned'
        process, log, path = self.start_init('stale-bootstrap', **config,
                                             LAKE_DIRECT_SNAPSHOT_PAUSE_MS='3000')
        try:
            self.wait_log(path, 'direct_snapshot_acquired')
            self.sql("UPDATE direct_bootstrap_fixture.claim SET generation=2, "
                     "worker_oid='snapshot_worker_2'::regrole::oid")
            self.check('stale initializer exits', process.wait(timeout=20) != 0, True)
            self.check('snapshot sees generation conflict',
                       'could not serialize access due to concurrent update' in path.read_text(), True)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
            log.close()
        self.check('stale initializer leaves no checkpoint', self.value(f'SELECT count(*) FROM {control}.stream'), '0')
        self.check('stale initializer leaves no mirrors', self.value("SELECT to_regnamespace('iceberg_mirror') IS NULL"), 't')
        stale_retry = self.command(self.initializer(**config), required=False)
        self.check('fresh snapshot cannot restore stale admission', stale_retry.returncode != 0 and
                   'bootstrap claim is stopped, stale, or unbound' in stale_retry.stderr, True)
        config['LAKE_DIRECT_USER'] = 'snapshot_worker_2'
        committed = self.command(self.initializer(**config, LAKE_DIRECT_EXIT_AFTER_SNAPSHOT_COMMIT='1'),
                                 required=False)
        self.check('cutover committed before initializer exit', committed.returncode != 0 and
                   'injected exit after snapshot COMMIT' in committed.stderr, True)
        ready = self.command(self.initializer(**config))
        self.check('scoped retry finds committed snapshot', 'direct_snapshot_already_ready' in ready.stderr, True)
        self.sql("INSERT INTO b VALUES (2,'after cutover')")
        self.command(self.worker(LAKE_DIRECT_CONTROL_SCHEMA=control))
        self.equal()
        self.wait(f'SELECT confirmed_flush_lsn=published_lsn FROM {control}.stream '
                  'JOIN pg_replication_slots USING(slot_name)', 't')
        self.journal_empty()


if __name__ == '__main__':
    sys.exit(ScopedSnapshot().run())
