#!/usr/bin/env python3
"""Exercise private native admission against packaged subscription records."""
import sys
from contextlib import closing

from probe import LocalIcebergProbe, ROOT
from session import Session


class ManagedAdmission(LocalIcebergProbe):
    def exercise(self):
        self.setup()
        self.sql('ALTER SUBSCRIPTION local_iceberg DISABLE')
        self.wait("SELECT health_state FROM lake_replication.subscription_status "
                  "WHERE subscription_name='local_iceberg'", 'stopped')
        self.check('packaged ownership is installed', self.value(
            "SELECT to_regclass('lake_replication.native_registration') IS NOT NULL"), 't')
        with closing(Session(self.sql_args())) as holder:
            holder.query("BEGIN; SELECT lake_replication.lock_target_claim('iceberg_mirror')")
            competing = self.sql("SET lock_timeout='250ms'; "
                                 "SELECT lake_replication.lock_target_claim('iceberg_mirror')", required=False)
            self.check('same schema waits for ownership transaction',
                       competing.returncode != 0 and '55P03' in competing.stderr, True)
            self.sql("SET lock_timeout='250ms'; SELECT lake_replication.lock_target_claim('independent_mirror')")
            holder.query('ROLLBACK')
        with closing(Session(self.sql_args())) as holder:
            holder.query("BEGIN; SELECT lake_replication.lock_target_claim('iceberg_mirror')")
            for statement in (
                "UPDATE lake_replication.worker_launch_config SET destination_schema=destination_schema",
                "UPDATE lake_replication.relations SET destination_relation=destination_relation "
                "WHERE destination_relation IS NOT NULL",
            ):
                blocked = self.sql("SET lock_timeout='250ms'; " + statement, required=False)
                self.check('journal writer participates in target fence',
                           blocked.returncode != 0 and '55P03' in blocked.stderr, True)
            holder.query('ROLLBACK')
        subscription, generation = self.value("""
            SELECT subscription_id || ':' || config_generation
            FROM lake_replication.subscriptions
            JOIN lake_replication.worker_launch_config USING(subscription_id)
            WHERE subscription_name='local_iceberg'
        """).split(':')
        subscription, generation = int(subscription), int(generation)
        self.sql(f"SELECT lake_replication.assert_native_target_available({subscription},'iceberg_mirror')")
        occupied = self.sql("SELECT lake_replication.assert_native_target_available(0,'iceberg_mirror')",
                            required=False)
        self.check('another subscription cannot claim a journal target schema',
                   occupied.returncode != 0 and 'claimed by another subscription' in occupied.stderr, True)
        self.sql(f"""
            BEGIN;
            CREATE ROLE native_admission_sink LOGIN;
            CREATE ROLE native_admission_other LOGIN;
            GRANT USAGE ON SCHEMA lake_replication TO native_admission_sink,native_admission_other;
            GRANT EXECUTE ON FUNCTION lake_replication.assert_native_worker(bigint,bigint)
                TO native_admission_sink,native_admission_other;
            INSERT INTO lake_replication.native_registration
                (subscription_id,target_schema,slot_name,publication,publication_oid,source_tables,generation,worker_oid,
                 running,system_identifier,database_oid,timeline)
            SELECT s.subscription_id, launch.destination_schema, s.slot_name,
                s.publication_names[1], pub.oid, lake_replication.native_publication_tables(pub.oid,pub.pubname), launch.config_generation,
                'native_admission_sink'::regrole::oid, true,
                src.system_identifier, src.database_oid, src.timeline
            FROM lake_replication.subscriptions s
            JOIN lake_replication.sources src USING(source_id)
            JOIN lake_replication.worker_launch_config launch USING(subscription_id)
            JOIN pg_publication pub ON pub.pubname=s.publication_names[1]
            WHERE s.subscription_id={subscription};
            CREATE SCHEMA reserved_native;
            UPDATE lake_replication.native_registration SET target_schema='reserved_native'
                WHERE subscription_id={subscription};
            DO $$ BEGIN
                BEGIN
                    ALTER SCHEMA reserved_native RENAME TO renamed_native;
                    RAISE EXCEPTION 'reserved schema was renamed';
                EXCEPTION WHEN object_not_in_prerequisite_state THEN NULL;
                END;
                BEGIN
                    DROP SCHEMA reserved_native;
                    RAISE EXCEPTION 'reserved schema was dropped';
                EXCEPTION WHEN object_not_in_prerequisite_state THEN NULL;
                END;
            END $$;
            DO $$ BEGIN
                BEGIN
                    ALTER FOREIGN TABLE iceberg_mirror.a SET SCHEMA reserved_native;
                    RAISE EXCEPTION 'mapped target moved into a native reservation';
                EXCEPTION WHEN object_not_in_prerequisite_state THEN
                    IF SQLERRM <> 'mapped journal DDL conflicts with a native target claim' THEN
                        RAISE;
                    END IF;
                END;
            END $$;
            CREATE TABLE reserved_native.bound_target(id bigint) USING iceberg;
            SELECT lake_replication.bind_native_targets({subscription},
                ARRAY['reserved_native.bound_target'::regclass::oid]);
            DO $$ BEGIN
                BEGIN
                    DROP FOREIGN TABLE reserved_native.bound_target;
                    RAISE EXCEPTION 'native claim allowed replacement of its target';
                EXCEPTION WHEN object_not_in_prerequisite_state THEN
                    IF SQLERRM <> 'cannot drop or move a bound native target' THEN RAISE; END IF;
                END;
            END $$;
            DELETE FROM lake_replication.native_target_identity WHERE subscription_id={subscription};
            UPDATE lake_replication.native_registration SET target_schema='iceberg_mirror'
                WHERE subscription_id={subscription};
            DO $$ BEGIN
                BEGIN
                    UPDATE lake_replication.worker_launch_config
                    SET destination_schema=destination_schema WHERE subscription_id={subscription};
                    RAISE EXCEPTION 'journal launch bypassed native ownership';
                EXCEPTION WHEN object_not_in_prerequisite_state THEN
                    IF SQLERRM <> 'journal launch conflicts with a native target claim' THEN
                        RAISE;
                    END IF;
                END;
            END $$;
            DO $$ BEGIN
                BEGIN
                    UPDATE lake_replication.relations SET destination_relation=destination_relation
                    WHERE subscription_id={subscription} AND destination_relation IS NOT NULL;
                    RAISE EXCEPTION 'journal mapping bypassed native ownership';
                EXCEPTION WHEN object_not_in_prerequisite_state THEN
                    IF SQLERRM <> 'journal mapping conflicts with a native target claim' THEN
                        RAISE;
                    END IF;
                END;
            END $$;
            UPDATE lake_replication.service_status SET desired_state='running'
                WHERE subscription_id={subscription};
            UPDATE lake_replication.worker_launch_config SET desired_state='running'
                WHERE subscription_id={subscription};
            UPDATE lake_replication.worker_launch_config SET publication_mode='native'
                WHERE subscription_id={subscription};
            DO $$ BEGIN
                BEGIN
                    PERFORM lake_replication.assert_worker({subscription},{generation});
                    RAISE EXCEPTION 'journal worker admitted to native mode';
                EXCEPTION WHEN object_not_in_prerequisite_state THEN
                    IF SQLERRM <> 'managed worker is stopped or obsolete' THEN RAISE; END IF;
                END;
            END $$;
            SET SESSION AUTHORIZATION native_admission_sink;
            SELECT lake_replication.assert_native_worker({subscription},{generation});
            {self.denied(subscription, generation + 1)}
            RESET SESSION AUTHORIZATION;
            SET SESSION AUTHORIZATION native_admission_other;
            {self.denied(subscription, generation)}
            RESET SESSION AUTHORIZATION;
            UPDATE lake_replication.native_registration SET timeline=timeline+1
                WHERE subscription_id={subscription};
            SET SESSION AUTHORIZATION native_admission_sink;
            {self.denied(subscription, generation)}
            RESET SESSION AUTHORIZATION;
            UPDATE lake_replication.native_registration SET timeline=timeline-1
                WHERE subscription_id={subscription};
            UPDATE lake_replication.service_status SET desired_state='stopped'
                WHERE subscription_id={subscription};
            SET SESSION AUTHORIZATION native_admission_sink;
            {self.denied(subscription, generation)}
            RESET SESSION AUTHORIZATION;
            ROLLBACK;
        """)
        self.check('admission left the packaged subscription stopped', self.value(f'''
            SELECT desired_state FROM lake_replication.service_status
            WHERE subscription_id={subscription}'''), 'stopped')
        self.equal()
        dropped = self.sql('DROP FOREIGN TABLE iceberg_mirror.a', required=False)
        self.check('stopped subscription still protects its mapped target',
                   dropped.returncode != 0 and 'cannot drop a mapped journal target' in dropped.stderr, True)
        self.sql('DROP SUBSCRIPTION local_iceberg')
        self.check('subscription deletion releases ownership', self.value(
            'SELECT count(*) FROM lake_replication.journal_target_ownership'), '0')
        self.equal()
        self.sql('DROP FOREIGN TABLE iceberg_mirror.a')

    @staticmethod
    def denied(subscription, generation):
        return f"""DO $$ BEGIN
            BEGIN
                PERFORM lake_replication.assert_native_worker({subscription},{generation});
                RAISE EXCEPTION 'native admission unexpectedly succeeded';
            EXCEPTION WHEN insufficient_privilege THEN NULL;
            END;
        END $$;"""


if __name__ == '__main__':
    sys.exit(ManagedAdmission().run())
