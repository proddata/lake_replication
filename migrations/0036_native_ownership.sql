BEGIN;

-- Keep native registration controller-private pending managed dispatch.
ALTER TABLE lake_replication.worker_launch_config ADD COLUMN publication_mode text
    NOT NULL DEFAULT 'journaled' CHECK (publication_mode IN ('journaled', 'native'));

CREATE TABLE lake_replication.native_registration (
    subscription_id bigint PRIMARY KEY REFERENCES lake_replication.subscriptions ON DELETE CASCADE,
    target_schema name NOT NULL UNIQUE,
    slot_name name NOT NULL UNIQUE,
    publication name NOT NULL,
    generation bigint NOT NULL CHECK (generation > 0),
    worker_oid oid NOT NULL UNIQUE,
    running boolean NOT NULL DEFAULT false,
    system_identifier numeric(20,0) NOT NULL,
    database_oid oid NOT NULL,
    timeline bigint NOT NULL CHECK (timeline > 0),
    CHECK (target_schema::text <> '' AND slot_name::text <> '' AND publication::text <> '')
);
REVOKE ALL ON lake_replication.native_registration FROM PUBLIC;

-- Hold both the service and launch fences through the caller's transaction.
-- The registration follows them in lock order. An admitted caller must still
-- validate the durable activation receipt and logical slot replay boundary.
CREATE FUNCTION lake_replication.assert_native_worker(
    p_subscription_id bigint, p_generation bigint
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF pg_is_in_recovery() THEN
        RAISE EXCEPTION 'native publication requires a PostgreSQL primary' USING ERRCODE='55000';
    END IF;
    PERFORM FROM lake_replication.service_status
        WHERE subscription_id=p_subscription_id AND desired_state='running'
        FOR KEY SHARE NOWAIT;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native worker is stopped or obsolete' USING ERRCODE='42501';
    END IF;
    PERFORM FROM lake_replication.worker_launch_config
        WHERE subscription_id=p_subscription_id AND desired_state='running'
          AND config_generation=p_generation
        FOR SHARE NOWAIT;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native worker is stopped or obsolete' USING ERRCODE='42501';
    END IF;
    PERFORM FROM lake_replication.native_registration n
        JOIN lake_replication.subscriptions s USING(subscription_id)
        JOIN lake_replication.sources src USING(source_id)
        JOIN lake_replication.worker_launch_config launch USING(subscription_id)
        WHERE n.subscription_id=p_subscription_id AND n.generation=p_generation AND n.running
          AND launch.publication_mode='native'
          AND n.worker_oid=session_user::regrole::oid
          AND s.slot_name=n.slot_name AND s.publication_names=ARRAY[n.publication::text]
          AND launch.slot_name=n.slot_name::text AND launch.publication_name=n.publication::text
          AND launch.destination_schema=n.target_schema::text
          AND launch.source_database=current_database() AND launch.destination_database=current_database()
          AND src.system_identifier=n.system_identifier AND src.database_oid=n.database_oid
          AND src.timeline=n.timeline
          AND n.system_identifier=(pg_control_system()).system_identifier::numeric
          AND n.database_oid=(SELECT oid FROM pg_database WHERE datname=current_database())
          AND n.timeline=(pg_control_checkpoint()).timeline_id
        FOR SHARE OF n, s, src NOWAIT;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native worker registration or source identity does not match' USING ERRCODE='42501';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.assert_native_worker(bigint,bigint) FROM PUBLIC;

COMMENT ON TABLE lake_replication.native_registration IS
    'Private native admission reservations. Cross-mode target claims and launcher dispatch are required before enabling managed native publication.';

CREATE TABLE lake_replication.target_claim_fence (target_schema name PRIMARY KEY);
REVOKE ALL ON lake_replication.target_claim_fence FROM PUBLIC;

CREATE FUNCTION lake_replication.lock_target_claim(p_target_schema name)
RETURNS void LANGUAGE sql SET search_path = pg_catalog, pg_temp AS $$
    INSERT INTO lake_replication.target_claim_fence VALUES (p_target_schema)
    ON CONFLICT (target_schema) DO UPDATE SET target_schema = EXCLUDED.target_schema;
$$;
REVOKE ALL ON FUNCTION lake_replication.lock_target_claim(name) FROM PUBLIC;

CREATE FUNCTION lake_replication.assert_native_target_available(
    p_subscription_id bigint, p_target_schema name
) RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF p_subscription_id IS NULL OR p_target_schema IS NULL OR p_target_schema = '' THEN
        RAISE EXCEPTION 'native target preflight requires a subscription and target schema';
    END IF;
    PERFORM lake_replication.lock_target_claim(p_target_schema);
    IF EXISTS (
        SELECT FROM lake_replication.native_registration n
        WHERE n.subscription_id <> p_subscription_id AND n.target_schema = p_target_schema
    ) OR EXISTS (
        SELECT FROM lake_replication.worker_launch_config launch
        WHERE launch.subscription_id <> p_subscription_id
          AND launch.destination_database = current_database()
          AND launch.destination_schema::name = p_target_schema
    ) OR EXISTS (
        SELECT FROM lake_replication.relations r
        JOIN pg_class target ON target.oid = r.destination_relation
        JOIN pg_namespace ns ON ns.oid = target.relnamespace
        WHERE r.subscription_id <> p_subscription_id AND ns.nspname = p_target_schema
    ) THEN
        RAISE EXCEPTION 'native target schema is claimed by another subscription'
            USING ERRCODE = '55000';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.assert_native_target_available(bigint,name) FROM PUBLIC;

-- Journal workers can write mappings directly. Fence the metadata write
-- itself so the same rule applies to calls through older worker binaries.
CREATE FUNCTION lake_replication.guard_journal_target_claim()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    mapped_schema name;
BEGIN
    IF NEW.destination_relation IS NULL THEN
        RETURN NEW;
    END IF;
    SELECT ns.nspname INTO STRICT mapped_schema
    FROM pg_class target JOIN pg_namespace ns ON ns.oid = target.relnamespace
    WHERE target.oid = NEW.destination_relation;
    PERFORM lake_replication.lock_target_claim(mapped_schema);
    IF EXISTS (
        SELECT FROM lake_replication.native_registration n
        WHERE n.target_schema = mapped_schema
    ) THEN
        RAISE EXCEPTION 'journal mapping conflicts with a native target claim'
            USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION lake_replication.guard_journal_target_claim() FROM PUBLIC;
CREATE TRIGGER guard_journal_target_claim
BEFORE INSERT OR UPDATE OF destination_relation, subscription_id ON lake_replication.relations
FOR EACH ROW EXECUTE FUNCTION lake_replication.guard_journal_target_claim();

CREATE FUNCTION lake_replication.guard_native_reservation()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM lake_replication.assert_native_target_available(NEW.subscription_id, NEW.target_schema);
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION lake_replication.guard_native_reservation() FROM PUBLIC;
CREATE TRIGGER guard_native_reservation
BEFORE INSERT OR UPDATE OF subscription_id, target_schema ON lake_replication.native_registration
FOR EACH ROW EXECUTE FUNCTION lake_replication.guard_native_reservation();

CREATE FUNCTION lake_replication.guard_journal_launch_target()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF NEW.publication_mode = 'journaled' AND NEW.destination_database = current_database() THEN
        PERFORM lake_replication.lock_target_claim(NEW.destination_schema::name);
        IF EXISTS (
            SELECT FROM lake_replication.native_registration n
            WHERE n.target_schema = NEW.destination_schema::name
        ) THEN
            RAISE EXCEPTION 'journal launch conflicts with a native target claim'
                USING ERRCODE = '55000';
        END IF;
    END IF;
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION lake_replication.guard_journal_launch_target() FROM PUBLIC;
CREATE TRIGGER guard_journal_launch_target
BEFORE INSERT OR UPDATE OF subscription_id, destination_database, destination_schema, publication_mode
ON lake_replication.worker_launch_config
FOR EACH ROW EXECUTE FUNCTION lake_replication.guard_journal_launch_target();

-- A mapped relation can enter a reserved schema without a mapping UPDATE.
-- Check the resulting catalog identity while PostgreSQL still holds the DDL locks.
CREATE FUNCTION lake_replication.guard_mapped_target_ddl()
RETURNS event_trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    mapped_schema name;
BEGIN
    FOR mapped_schema IN
        SELECT DISTINCT ns.nspname
        FROM pg_event_trigger_ddl_commands() command
        JOIN pg_class target ON command.classid = 'pg_class'::regclass AND command.objid = target.oid
        JOIN pg_namespace ns ON ns.oid = target.relnamespace
        JOIN lake_replication.relations mapping ON mapping.destination_relation = target.oid
        ORDER BY ns.nspname
    LOOP
        PERFORM lake_replication.lock_target_claim(mapped_schema);
        IF EXISTS (SELECT FROM lake_replication.native_registration n WHERE n.target_schema = mapped_schema) THEN
            RAISE EXCEPTION 'mapped journal DDL conflicts with a native target claim' USING ERRCODE = '55000';
        END IF;
    END LOOP;
END $$;
REVOKE ALL ON FUNCTION lake_replication.guard_mapped_target_ddl() FROM PUBLIC;
CREATE EVENT TRIGGER guard_mapped_target_ddl ON ddl_command_end
WHEN TAG IN ('ALTER TABLE', 'ALTER FOREIGN TABLE')
EXECUTE FUNCTION lake_replication.guard_mapped_target_ddl();

CREATE FUNCTION lake_replication.guard_mapped_target_drop()
RETURNS event_trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF EXISTS (
        SELECT FROM pg_event_trigger_dropped_objects() dropped
        JOIN lake_replication.relations mapping ON mapping.destination_relation = dropped.objid
        WHERE dropped.classid = 'pg_class'::regclass AND dropped.objsubid = 0
    ) THEN
        RAISE EXCEPTION 'cannot drop a mapped journal target' USING ERRCODE = '55000';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.guard_mapped_target_drop() FROM PUBLIC;
CREATE EVENT TRIGGER guard_mapped_target_drop ON sql_drop
WHEN TAG IN ('DROP TABLE', 'DROP FOREIGN TABLE', 'DROP SCHEMA')
EXECUTE FUNCTION lake_replication.guard_mapped_target_drop();

ALTER TABLE lake_replication.native_registration ADD COLUMN target_namespace oid;

CREATE FUNCTION lake_replication.bind_native_target_namespace()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM lake_replication.lock_target_claim(NEW.target_schema);
    SELECT oid INTO NEW.target_namespace FROM pg_namespace WHERE nspname=NEW.target_schema;
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION lake_replication.bind_native_target_namespace() FROM PUBLIC;
CREATE TRIGGER bind_native_target_namespace
BEFORE INSERT OR UPDATE OF target_schema ON lake_replication.native_registration
FOR EACH ROW EXECUTE FUNCTION lake_replication.bind_native_target_namespace();

CREATE FUNCTION lake_replication.guard_native_namespace()
RETURNS event_trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    changed name;
BEGIN
    FOR changed IN
        SELECT ns.nspname FROM pg_event_trigger_ddl_commands() cmd
        JOIN pg_namespace ns ON cmd.classid='pg_namespace'::regclass AND cmd.objid=ns.oid
        ORDER BY ns.nspname
    LOOP
        PERFORM lake_replication.lock_target_claim(changed);
    END LOOP;
    IF EXISTS (
        SELECT FROM lake_replication.native_registration claim
        LEFT JOIN pg_namespace ns ON ns.oid=claim.target_namespace
        WHERE claim.target_namespace IS NOT NULL AND ns.nspname IS DISTINCT FROM claim.target_schema
    ) THEN
        RAISE EXCEPTION 'cannot change a reserved native target schema identity' USING ERRCODE='55000';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.guard_native_namespace() FROM PUBLIC;
CREATE EVENT TRIGGER guard_native_namespace ON ddl_command_end
WHEN TAG IN ('ALTER SCHEMA', 'DROP SCHEMA')
EXECUTE FUNCTION lake_replication.guard_native_namespace();

CREATE OR REPLACE FUNCTION lake_replication.assert_worker(p_subscription_id bigint,p_generation bigint)
RETURNS void LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,lake_replication,pg_temp AS $$
DECLARE desired text; generation bigint; launch_desired text; mode text;
BEGIN
 IF p_generation<=0 THEN RAISE EXCEPTION 'managed worker generation is required' USING ERRCODE='55000'; END IF;
 -- Heartbeats take NO KEY UPDATE on this row. Allow them while retaining
 -- conflict with stop's explicit FOR UPDATE and with deletion of the service.
 SELECT desired_state INTO desired FROM service_status WHERE subscription_id=p_subscription_id FOR KEY SHARE NOWAIT;
 IF NOT FOUND OR desired<>'running' THEN
  RAISE EXCEPTION 'managed worker is stopped or obsolete' USING ERRCODE='55000';
 END IF;
 SELECT config_generation,desired_state,publication_mode INTO generation,launch_desired,mode FROM worker_launch_config
 WHERE subscription_id=p_subscription_id FOR SHARE NOWAIT;
 IF NOT FOUND OR generation<>p_generation OR launch_desired<>'running' OR mode<>'journaled' THEN
  RAISE EXCEPTION 'managed worker is stopped or obsolete' USING ERRCODE='55000';
 END IF;
 PERFORM 1 FROM checkpoint_ingress i JOIN checkpoint_publication p USING(subscription_id)
 WHERE i.subscription_id=p_subscription_id AND i.staged_lsn>=p.published_lsn;
 IF NOT FOUND THEN
  RAISE EXCEPTION 'checkpoint state is incomplete or invalid' USING ERRCODE='55000';
 END IF;
 -- Lazy creation avoids generating duplicate policy rows during pg_dump restore.
 INSERT INTO journal_limits(subscription_id) VALUES(p_subscription_id) ON CONFLICT DO NOTHING;
END $$;

-- Called by the trusted cutover transaction after creating all mirror tables.
-- Names alone cannot authorize a replacement relation.
CREATE TABLE lake_replication.native_target_identity (
    target_oid oid PRIMARY KEY,
    subscription_id bigint NOT NULL REFERENCES lake_replication.native_registration ON DELETE CASCADE
);
REVOKE ALL ON lake_replication.native_target_identity FROM PUBLIC;

CREATE FUNCTION lake_replication.bind_native_targets(p_subscription_id bigint, p_targets oid[])
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    reservation lake_replication.native_registration%ROWTYPE;
    namespace_oid oid;
BEGIN
    SELECT * INTO STRICT reservation FROM lake_replication.native_registration
    WHERE subscription_id=p_subscription_id FOR UPDATE;
    PERFORM lake_replication.lock_target_claim(reservation.target_schema);
    SELECT oid INTO STRICT namespace_oid FROM pg_namespace WHERE nspname=reservation.target_schema;
    IF (reservation.target_namespace IS NOT NULL AND reservation.target_namespace<>namespace_oid)
       OR coalesce(cardinality(p_targets),0) NOT BETWEEN 1 AND 64
       OR (SELECT count(*) FROM pg_class c WHERE c.oid=ANY(p_targets)
           AND c.relnamespace=namespace_oid AND c.relkind='f') <> cardinality(p_targets)
       OR EXISTS (SELECT FROM lake_replication.journal_target_ownership WHERE target_oid=ANY(p_targets))
       OR EXISTS (SELECT FROM lake_replication.native_target_identity WHERE subscription_id=p_subscription_id) THEN
        RAISE EXCEPTION 'invalid or already bound native targets' USING ERRCODE='55000';
    END IF;
    UPDATE lake_replication.native_registration SET target_namespace=namespace_oid
    WHERE subscription_id=p_subscription_id;
    INSERT INTO lake_replication.native_target_identity
    SELECT target, p_subscription_id FROM unnest(p_targets) target ORDER BY target;
END $$;
REVOKE ALL ON FUNCTION lake_replication.bind_native_targets(bigint,oid[]) FROM PUBLIC;

CREATE FUNCTION lake_replication.guard_native_target_identity()
RETURNS event_trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF EXISTS (
        SELECT FROM lake_replication.native_target_identity identity
        JOIN lake_replication.native_registration reservation USING(subscription_id)
        LEFT JOIN pg_class target ON target.oid=identity.target_oid
        WHERE target.relnamespace IS DISTINCT FROM reservation.target_namespace
    ) THEN
        RAISE EXCEPTION 'cannot drop or move a bound native target' USING ERRCODE='55000';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.guard_native_target_identity() FROM PUBLIC;
CREATE EVENT TRIGGER guard_native_target_identity ON ddl_command_end
WHEN TAG IN ('ALTER TABLE', 'ALTER FOREIGN TABLE', 'DROP TABLE', 'DROP FOREIGN TABLE', 'DROP SCHEMA')
EXECUTE FUNCTION lake_replication.guard_native_target_identity();

COMMIT;
