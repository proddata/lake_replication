#!/usr/bin/env python3
"""Exercise range validation, grouping and ordered fallback in one WAL fixture."""
import hashlib
import sys

from fallback_check import Fallback
from wal_check import HERE


class Combined(Fallback):
    def publisher_sql(self):
        return (HERE / 'combined_publish.sql').read_text()

    def bootstrap(self):
        super().bootstrap()
        overlay = (HERE / 'candidate_validation.sql').read_text()
        self.sql(overlay)
        self.evidence.update(scope=__doc__,
                             validation_sql_sha256=hashlib.sha256(overlay.encode()).hexdigest())

    def check_receipts(self):
        super().check_receipts()
        before = self.snapshot()
        self.sql("""
            BEGIN;
            DO $$
            DECLARE
                before lake_direct.stream%ROWTYPE;
                meta jsonb := jsonb_build_object('remote_relation_id',
                    'public.a'::regclass::oid::bigint,'relation_schema_version',1);
                original jsonb := jsonb_build_array(
                    meta || '{"operation":"insert","new_tuple":{"id":"700","note":null}}',
                    meta || '{"operation":"delete","old_tuple":{"id":"700"}}');
            BEGIN
                SELECT * INTO STRICT before FROM lake_direct.stream;
                IF NOT lake_direct.publish(before.published_lsn, before.published_lsn+1,
                       before.published_lsn+2, original, 2) THEN
                    RAISE EXCEPTION 'canceled publication missing';
                END IF;
                IF NOT EXISTS (SELECT FROM lake_direct.stream WHERE commits=before.commits+2
                               AND publications=before.publications+1
                               AND published_lsn=before.published_lsn+2) THEN
                    RAISE EXCEPTION 'invalid canceled publication progress';
                END IF;
                IF EXISTS (SELECT FROM iceberg_mirror.a WHERE id=700) THEN
                    RAISE EXCEPTION 'canceled key became visible';
                END IF;
                PERFORM set_config('lake_direct.fold_mode','folded',true);
                IF lake_direct.publish(before.published_lsn, before.published_lsn+1,
                       before.published_lsn+2, original, 2) THEN
                    RAISE EXCEPTION 'strategy change reapplied publication';
                END IF;
                BEGIN
                    PERFORM lake_direct.publish(before.published_lsn, before.published_lsn+1,
                        before.published_lsn+2, '[]'::jsonb, 2);
                    RAISE EXCEPTION 'reduced payload authenticated a retry';
                EXCEPTION WHEN raise_exception THEN
                    IF SQLERRM <> 'stale or conflicting publication boundary' THEN RAISE; END IF;
                END;
            END $$;
            ROLLBACK;
        """)
        self.check('canceled publication and strategy retry roll back', self.snapshot(), before)


if __name__ == '__main__':
    sys.exit(Combined().run())
