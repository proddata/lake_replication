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
            CREATE TABLE {control}.bootstrap_claim (
                target_schema name PRIMARY KEY, slot_name name UNIQUE NOT NULL,
                publication name NOT NULL, generation bigint NOT NULL);
            INSERT INTO {control}.bootstrap_claim VALUES
                ('iceberg_mirror','wal_direct_slot','wal_direct_pub',1);
            ALTER FUNCTION {control}.bootstrap(name,name,name,pg_lsn,text,text,bigint,bigint,bigint,bigint)
                RENAME TO bootstrap_unmanaged;
            CREATE FUNCTION {control}.bootstrap(name,name,name,pg_lsn,text,text,bigint,bigint,bigint,bigint)
            RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog AS $$
            BEGIN
                PERFORM FROM {control}.bootstrap_claim WHERE slot_name=$1 AND publication=$2
                    AND target_schema=$3 AND generation=current_setting('lake_direct.bootstrap_generation')::bigint
                    FOR SHARE;
                IF NOT FOUND THEN RAISE EXCEPTION 'stale bootstrap claim'; END IF;
                RETURN {control}.bootstrap_unmanaged($1,$2,$3,$4,$5,$6,$7,$8,$9,$10);
            END $$;
            REVOKE ALL ON FUNCTION {control}.bootstrap(name,name,name,pg_lsn,text,text,bigint,bigint,bigint,bigint)
                FROM PUBLIC;
            ALTER ROLE postgres SET lake_direct.bootstrap_generation='1';
        """)
        config = {'LAKE_DIRECT_CONTROL_SCHEMA': control}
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
            self.sql(f'UPDATE {control}.bootstrap_claim SET generation=2')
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
        self.sql("ALTER ROLE postgres SET lake_direct.bootstrap_generation='2'")
        committed = self.command(self.initializer(**config, LAKE_DIRECT_EXIT_AFTER_SNAPSHOT_COMMIT='1'),
                                 required=False)
        self.check('cutover committed before initializer exit', committed.returncode != 0 and
                   'injected exit after snapshot COMMIT' in committed.stderr, True)
        ready = self.command(self.initializer(**config))
        self.check('scoped retry finds committed snapshot', 'direct_snapshot_already_ready' in ready.stderr, True)
        self.sql("INSERT INTO b VALUES (2,'after cutover')")
        self.command(self.worker(**config))
        self.equal()
        self.wait(f'SELECT confirmed_flush_lsn=published_lsn FROM {control}.stream '
                  'JOIN pg_replication_slots USING(slot_name)', 't')
        self.journal_empty()


if __name__ == '__main__':
    sys.exit(ScopedSnapshot().run())
