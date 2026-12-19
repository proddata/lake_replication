#!/usr/bin/env python3
"""Automatic ordered replay of narrowly eligible ordinary WAL windows."""
import hashlib
import sys

from fallback import fallback_sql
from guard_check import GuardProbe
from wal_check import HERE


# Synthetic request positions never leave this transaction or feed the receiver.
RETRIES = """
BEGIN;
DO $$
DECLARE
    base pg_lsn := (SELECT published_lsn FROM lake_direct.stream);
    meta jsonb := jsonb_build_object('remote_relation_id','public.a'::regclass::oid::bigint,
                                    'relation_schema_version',1);
    move jsonb := meta || '{"operation":"update","old_tuple":{"id":"1"},"new_tuple":{"id":"99","note":null}}';
    trunc jsonb := meta || '{"operation":"truncate"}';
    trial record;
BEGIN
    FOR trial IN SELECT * FROM (VALUES
        (jsonb_build_array(jsonb_set(move,'{new_tuple,id}','"2"')),'initial state mismatch%'),
        (jsonb_build_array(jsonb_set(move,'{old_tuple,id}','"98"')),'initial state mismatch%'),
        (jsonb_build_array(move #- '{new_tuple,note}'),'unsupported fold change'),
        (jsonb_build_array(move || '{"extra":true}'),'unsupported fold change'),
        (jsonb_build_array(trunc || '{"extra":true}'),'invalid truncate'),
        (jsonb_build_array(trunc,meta || '{"operation":"insert","new_tuple":{"id":"5"}}'),
            'invalid truncate suffix'),
        (jsonb_build_array(move,trunc),'ambiguous fallback window')
    ) AS cases(changes,expected) LOOP
        BEGIN
            PERFORM lake_direct.publish(base,base+1,base+2,trial.changes,1);
            RAISE EXCEPTION 'invalid fallback accepted';
        EXCEPTION WHEN raise_exception THEN
            IF SQLERRM NOT LIKE trial.expected THEN RAISE; END IF;
        END;
    END LOOP;
    IF NOT lake_direct.publish(base,base+1,base+2,jsonb_build_array(move),1) THEN
        RAISE EXCEPTION 'missing publication';
    END IF;
    IF lake_direct.publish(base,base+1,base+2,jsonb_build_array(move),1) THEN
        RAISE EXCEPTION 'reapplied key move';
    END IF;
    BEGIN
        PERFORM lake_direct.publish(base,base+1,base+2,jsonb_build_array(trunc),1);
        RAISE EXCEPTION 'conflicting operation accepted';
    EXCEPTION WHEN raise_exception THEN
        IF SQLERRM <> 'stale or conflicting publication boundary' THEN RAISE; END IF;
    END;
END $$;
ROLLBACK;
"""


class Fallback(GuardProbe):
    def publisher_sql(self):
        return fallback_sql((HERE / 'publish.sql').read_bytes())

    def check_receipts(self):
        before = self.snapshot()
        self.sql(RETRIES)
        self.check('synthetic fallback retries roll back', self.snapshot(), before)

    def exercise(self):
        overlay = self.publisher_sql()
        self.evidence.update(scope=__doc__, recovery='exit after ordered publication, restart on retained WAL',
                             publication_sql_sha256=hashlib.sha256(overlay.encode()).hexdigest(),
                             direct_binary_sha256=self.command(self.compose + ['exec', '-T', 'postgres',
                             'sha256sum', '/usr/local/bin/lake-replication-direct']).stdout.split()[0])
        self.bootstrap()
        self.sql(overlay)
        self.check_receipts()
        before = self.snapshot()
        # A foreign mirror has no unique index. Deliberately corrupt one old
        # key in a transaction and prove the original window cannot publish.
        duplicate = self.sql('''BEGIN;
            INSERT INTO iceberg_mirror.a VALUES (1,'duplicate');
            SELECT lake_direct.publish(published_lsn,published_lsn+1,published_lsn+2,
                jsonb_build_array(jsonb_build_object('remote_relation_id','a'::regclass::oid::bigint,
                  'relation_schema_version',1,'operation','update','old_tuple','{"id":"1"}'::jsonb,
                  'new_tuple','{"id":"50","note":"seed"}'::jsonb)),1) FROM lake_direct.stream;
            ROLLBACK;''', required=False)
        self.check('duplicate old identity rejected', duplicate.returncode != 0 and
                   'initial state mismatch' in duplicate.stderr, True)
        self.check('duplicate test preserved state', self.snapshot(), before)
        previous = self.state()
        self.sql("BEGIN; UPDATE b SET note='before move' WHERE id=1; COMMIT; "
                 "BEGIN; UPDATE a SET id=50 WHERE id=1; COMMIT;")
        failed = self.command(self.worker(LAKE_DIRECT_MAX_COMMITS='2', LAKE_DIRECT_PUBLISH_INTERVAL_MS='60000',
                                         LAKE_DIRECT_EXIT_BEFORE_FEEDBACK='1'), required=False)
        (self.output / 'exit.log').write_text(failed.stderr)
        self.check('exit after key change publication', failed.returncode != 0 and
                   'injected exit after publication before feedback' in failed.stderr, True)
        self.check('original progress committed', self.counts(), (2, 1))
        self.check('durable receipt precedes feedback', self.value(f"""SELECT last_digest LIKE 'fold-v1:%'
            AND confirmed_flush_lsn<='{previous}'::pg_lsn AND published_lsn>'{previous}'::pg_lsn
            FROM lake_direct.stream JOIN pg_replication_slots USING(slot_name)"""), 't')
        self.equal()
        self.sql("BEGIN; UPDATE b SET note='before truncate' WHERE id=1; COMMIT; "
                 "BEGIN; TRUNCATE a; INSERT INTO a VALUES(50,'replacement'); COMMIT;")
        self.recover('restart skips key move and applies truncate', (4, 2))
        self.sql("ALTER FOREIGN TABLE iceberg_mirror.a ALTER COLUMN note SET DEFAULT 'unsafe'")
        self.reject('target-default', 'UPDATE a SET id=51 WHERE id=50',
                    'direct prototype target is outside the qualified subset')
        self.sql('ALTER FOREIGN TABLE iceberg_mirror.a ALTER COLUMN note DROP DEFAULT')
        self.recover('repaired target', (6, 3))
        self.sql("BEGIN; INSERT INTO a VALUES(52,'first'); COMMIT; "
                 "BEGIN; UPDATE a SET note='last' WHERE id=52; COMMIT;")
        self.recover('ordinary window after fallback', (8, 4))
        self.reject('source-drift', 'ALTER TABLE a ADD COLUMN extra text; UPDATE a SET id=55 WHERE id=51',
                    'frozen relation descriptor changed')
        self.journal_empty()
        self.sql("SELECT pg_drop_replication_slot('wal_direct_slot')")


if __name__ == '__main__':
    sys.exit(Fallback().run())
