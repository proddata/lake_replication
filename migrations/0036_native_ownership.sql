BEGIN;

-- Keep native registration controller-private pending managed dispatch.
ALTER TABLE lake_replication.worker_launch_config ADD COLUMN publication_mode text
    NOT NULL DEFAULT 'journaled' CHECK (publication_mode IN ('journaled', 'native'));

-- A terminal admission failure follows the reservation until explicit rebuild.
ALTER TABLE lake_replication.worker_launch_config ADD COLUMN native_failure text
    CHECK (native_failure IS NULL OR (publication_mode='native' AND
        native_failure IN ('resync_required','invalid_control','incomplete_activation','buffer_limit','retry_exhausted','startup_failed')));

ALTER TABLE lake_replication.worker_launch_config
    ADD COLUMN native_sql_login boolean NOT NULL DEFAULT false,
    ADD CONSTRAINT native_sql_login_local CHECK (
        NOT native_sql_login OR (publication_mode='native' AND credential_file IS NULL));

CREATE TABLE lake_replication.native_registration (
    subscription_id bigint PRIMARY KEY REFERENCES lake_replication.subscriptions ON DELETE CASCADE,
    target_schema name NOT NULL UNIQUE,
    slot_name name NOT NULL UNIQUE,
    publication name NOT NULL,
    publication_oid oid NOT NULL,
    source_tables oid[] NOT NULL CHECK (cardinality(source_tables) BETWEEN 1 AND 32),
    generation bigint NOT NULL CHECK (generation > 0),
    worker_oid oid NOT NULL UNIQUE,
    operator_oid oid,
    running boolean NOT NULL DEFAULT false,
    slot_state text NOT NULL DEFAULT 'pending' CHECK (slot_state IN ('pending','provisioning','ready')),
    system_identifier numeric(20,0) NOT NULL,
    database_oid oid NOT NULL,
    timeline bigint NOT NULL CHECK (timeline > 0),
    CHECK (target_schema::text <> '' AND slot_name::text <> '' AND publication::text <> '')
);
REVOKE ALL ON lake_replication.native_registration FROM PUBLIC;

-- Recheck the original SQL administrator and dedicated worker at each
-- admission. A grant to a different administrator cannot adopt a subscription.
CREATE FUNCTION lake_replication.native_login_authorized(p_admin oid,p_worker oid)
RETURNS boolean LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $$
    SELECT EXISTS (
        SELECT FROM pg_roles w
        JOIN pg_auth_members m ON m.roleid=w.oid AND m.member=p_admin AND m.admin_option
        JOIN pg_roles a ON a.oid=m.member AND a.rolcanlogin
        JOIN pg_roles g ON g.rolname='lake_replication_admin'
        WHERE w.oid=p_worker AND w.rolcanlogin AND NOT w.rolsuper AND NOT w.rolreplication
          AND NOT w.rolcreaterole AND NOT w.rolcreatedb AND NOT w.rolbypassrls
          AND pg_has_role(a.oid,g.oid,'USAGE')
          AND NOT EXISTS (SELECT FROM pg_auth_members WHERE member=w.oid)
    );
$$;
REVOKE ALL ON FUNCTION lake_replication.native_login_authorized(oid,oid) FROM PUBLIC;

-- Serialize publication DDL with registration. Updating the singleton also
-- forces an older repeatable-read snapshot to abort after a concurrent change.
CREATE TABLE lake_replication.native_publication_fence (id boolean PRIMARY KEY CHECK (id));
INSERT INTO lake_replication.native_publication_fence VALUES (true);
REVOKE ALL ON lake_replication.native_publication_fence FROM PUBLIC;

CREATE FUNCTION lake_replication.native_publication_tables(p_oid oid, p_name name)
RETURNS oid[] LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $$
    SELECT ARRAY(SELECT r.prrelid FROM pg_publication_rel r
                 WHERE r.prpubid=p.oid ORDER BY r.prrelid)
    FROM pg_publication p WHERE p.oid=p_oid AND p.pubname=p_name
      AND NOT p.puballtables AND NOT p.pubviaroot
      AND p.pubinsert AND p.pubupdate AND p.pubdelete AND p.pubtruncate
      AND NOT EXISTS (SELECT FROM pg_publication_namespace WHERE pnpubid=p.oid)
      AND NOT EXISTS (SELECT FROM pg_publication_rel r WHERE r.prpubid=p.oid
                      AND (r.prqual IS NOT NULL OR r.prattrs IS NOT NULL));
$$;
REVOKE ALL ON FUNCTION lake_replication.native_publication_tables(oid,name) FROM PUBLIC;

CREATE FUNCTION lake_replication.guard_native_publication()
RETURNS event_trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    UPDATE lake_replication.native_publication_fence SET id=true WHERE id;
    IF EXISTS (SELECT FROM lake_replication.native_registration n
               WHERE lake_replication.native_publication_tables(n.publication_oid,n.publication)
                     IS DISTINCT FROM n.source_tables) THEN
        RAISE EXCEPTION 'cannot change a publication used by a native Iceberg subscription'
            USING ERRCODE='55000', HINT='Drop the native subscription before changing its publication. Register a fresh subscription with a new mirror schema.';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.guard_native_publication() FROM PUBLIC;
CREATE EVENT TRIGGER guard_native_publication ON ddl_command_end
WHEN TAG IN ('ALTER PUBLICATION', 'DROP PUBLICATION', 'DROP TABLE', 'DROP SCHEMA', 'DROP OWNED')
EXECUTE FUNCTION lake_replication.guard_native_publication();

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
          AND config_generation=p_generation AND native_failure IS NULL
        FOR SHARE NOWAIT;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native worker is stopped or obsolete' USING ERRCODE='42501';
    END IF;
    PERFORM FROM lake_replication.native_registration n
        JOIN lake_replication.subscriptions s USING(subscription_id)
        JOIN lake_replication.sources src USING(source_id)
        JOIN lake_replication.worker_launch_config launch USING(subscription_id)
        WHERE n.subscription_id=p_subscription_id AND n.generation=p_generation AND n.running
          AND (NOT launch.native_sql_login OR lake_replication.native_login_authorized(n.operator_oid,n.worker_oid))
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

CREATE TABLE lake_replication.slot_claim_fence (slot_name name PRIMARY KEY);
REVOKE ALL ON lake_replication.slot_claim_fence FROM PUBLIC;

CREATE FUNCTION lake_replication.guard_local_slot_claim()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF NEW.source_database=current_database() AND NEW.source_address=NEW.destination_address THEN
        INSERT INTO lake_replication.slot_claim_fence VALUES (NEW.slot_name::name)
        ON CONFLICT (slot_name) DO UPDATE SET slot_name=EXCLUDED.slot_name;
        IF EXISTS (SELECT FROM lake_replication.native_registration n
                   WHERE n.slot_name=NEW.slot_name::name AND n.subscription_id<>NEW.subscription_id) THEN
            RAISE EXCEPTION 'local slot is claimed by another native subscription' USING ERRCODE='55000';
        END IF;
    END IF;
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION lake_replication.guard_local_slot_claim() FROM PUBLIC;
CREATE TRIGGER guard_local_slot_claim
BEFORE INSERT OR UPDATE OF subscription_id,source_database,source_address,destination_address,slot_name
ON lake_replication.worker_launch_config
FOR EACH ROW EXECUTE FUNCTION lake_replication.guard_local_slot_claim();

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
       OR coalesce(cardinality(p_targets),0) NOT BETWEEN 1 AND 32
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

-- Require the authenticated sink login and the original primary. Lifecycle
-- callers take the service row before locking launch and registration.
CREATE FUNCTION lake_replication.native_control_admitted(p_subscription_id bigint, p_generation bigint)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    RETURN NOT pg_is_in_recovery() AND EXISTS (
        SELECT FROM lake_replication.worker_launch_config launch
        JOIN lake_replication.native_registration n USING(subscription_id)
        JOIN lake_replication.subscriptions s USING(subscription_id)
        JOIN lake_replication.sources src USING(source_id)
        WHERE n.subscription_id=p_subscription_id AND n.worker_oid=session_user::regrole::oid
          AND (NOT launch.native_sql_login OR lake_replication.native_login_authorized(n.operator_oid,n.worker_oid))
          AND launch.publication_mode='native' AND launch.config_generation=p_generation
          AND n.generation=p_generation AND launch.desired_state='running' AND n.running
          AND n.slot_state='ready' AND launch.native_failure IS NULL
          AND s.slot_name=n.slot_name AND s.publication_names=ARRAY[n.publication::text]
          AND launch.slot_name=n.slot_name::text AND launch.publication_name=n.publication::text
          AND launch.destination_schema=n.target_schema::text
          AND launch.source_database=current_database() AND launch.destination_database=current_database()
          AND launch.source_address=launch.destination_address
          AND src.system_identifier=n.system_identifier AND src.database_oid=n.database_oid
          AND src.timeline=n.timeline
          AND n.system_identifier=(pg_control_system()).system_identifier::numeric
          AND n.database_oid=(SELECT oid FROM pg_database WHERE datname=current_database())
          AND n.timeline=(pg_control_checkpoint()).timeline_id
        FOR SHARE OF launch,n,s,src NOWAIT
    );
END $$;
REVOKE ALL ON FUNCTION lake_replication.native_control_admitted(bigint,bigint) FROM PUBLIC;

CREATE FUNCTION lake_replication.native_source_credentials(p_subscription_id bigint,p_generation bigint)
RETURNS TABLE(source_user text, source_password text, tls_mode text, tls_rootcert text, tls_hostname text)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE tls text[];
BEGIN
    IF NOT lake_replication.native_control_admitted(p_subscription_id,p_generation) THEN
        RAISE EXCEPTION 'native worker credential admission failed' USING ERRCODE='42501';
    END IF;
    tls := lake_replication.source_tls_settings(p_subscription_id);
    RETURN QUERY SELECT c.source_user,c.source_password,tls[1],tls[2],tls[3]
    FROM lake_replication.source_credentials(p_subscription_id) c;
END $$;
REVOKE ALL ON FUNCTION lake_replication.native_source_credentials(bigint,bigint) FROM PUBLIC;

CREATE FUNCTION lake_replication.native_service_state(p_subscription_id bigint,p_generation bigint)
RETURNS TABLE(desired_state text, subscription_state text)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF NOT lake_replication.native_control_admitted(p_subscription_id,p_generation) THEN
        RETURN QUERY SELECT 'stopped'::text, 'stopped'::text;
        RETURN;
    END IF;
    RETURN QUERY SELECT ss.desired_state, s.state FROM lake_replication.service_status ss
    JOIN lake_replication.subscriptions s USING(subscription_id)
    WHERE ss.subscription_id=p_subscription_id;
END $$;
REVOKE ALL ON FUNCTION lake_replication.native_service_state(bigint,bigint) FROM PUBLIC;

CREATE FUNCTION lake_replication.start_native_service(p_subscription_id bigint,p_generation bigint,p_pid bigint)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM FROM lake_replication.service_status WHERE subscription_id=p_subscription_id FOR NO KEY UPDATE;
    IF NOT FOUND OR NOT lake_replication.native_control_admitted(p_subscription_id,p_generation) THEN
        RAISE EXCEPTION 'native service start admission failed' USING ERRCODE='42501';
    END IF;
    PERFORM lake_replication.start_service(p_subscription_id,p_pid);
END $$;
REVOKE ALL ON FUNCTION lake_replication.start_native_service(bigint,bigint,bigint) FROM PUBLIC;

CREATE FUNCTION lake_replication.report_native_service_cycle(p_subscription_id bigint,p_generation bigint)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM FROM lake_replication.service_status
    WHERE subscription_id=p_subscription_id AND desired_state='running' FOR NO KEY UPDATE;
    IF FOUND AND lake_replication.native_control_admitted(p_subscription_id,p_generation) THEN
        PERFORM lake_replication.report_service_cycle(p_subscription_id,'running',0,0);
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.report_native_service_cycle(bigint,bigint) FROM PUBLIC;

CREATE FUNCTION lake_replication.report_native_service_failure(
    p_subscription_id bigint,p_generation bigint,p_error text,p_retry_ms bigint
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM FROM lake_replication.service_status
    WHERE subscription_id=p_subscription_id AND desired_state='running' FOR NO KEY UPDATE;
    IF FOUND AND lake_replication.native_control_admitted(p_subscription_id,p_generation) THEN
        PERFORM lake_replication.report_service_failure(p_subscription_id,left(p_error,2000),coalesce(p_retry_ms,0));
        IF p_retry_ms IS NULL THEN
            UPDATE lake_replication.service_status SET state='error', next_retry_at=NULL, supervisor_pid=NULL
            WHERE subscription_id=p_subscription_id;
        END IF;
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.report_native_service_failure(bigint,bigint,text,bigint) FROM PUBLIC;

CREATE FUNCTION lake_replication.report_native_service_stopped(p_subscription_id bigint,p_generation bigint)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM FROM lake_replication.service_status
    WHERE subscription_id=p_subscription_id AND desired_state='stopped' FOR NO KEY UPDATE;
    IF FOUND AND NOT pg_is_in_recovery() THEN
        PERFORM FROM lake_replication.worker_launch_config launch
        JOIN lake_replication.native_registration n USING(subscription_id)
        WHERE launch.subscription_id=p_subscription_id AND launch.publication_mode='native'
          AND launch.config_generation=p_generation AND n.generation=p_generation
          AND n.worker_oid=session_user::regrole::oid
          AND n.timeline=(pg_control_checkpoint()).timeline_id
        FOR SHARE OF launch,n;
        IF FOUND THEN
            PERFORM lake_replication.report_service_stopped(p_subscription_id);
        END IF;
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.report_native_service_stopped(bigint,bigint) FROM PUBLIC;

-- Called after the controller has taken the exclusive service fence and
-- removed the launch row. A failure leaves the reservation intact for retry.
CREATE FUNCTION lake_replication.drop_native_slot(p_subscription_id bigint)
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    reservation lake_replication.native_registration%ROWTYPE;
    slot record;
    deadline timestamptz := clock_timestamp() + interval '5 seconds';
BEGIN
    SELECT * INTO STRICT reservation FROM lake_replication.native_registration
    WHERE subscription_id=p_subscription_id FOR UPDATE;
    IF pg_is_in_recovery()
       OR reservation.timeline<>(pg_control_checkpoint()).timeline_id
       OR reservation.system_identifier<>(pg_control_system()).system_identifier::numeric
       OR reservation.database_oid<>(SELECT oid FROM pg_database WHERE datname=current_database()) THEN
        RAISE EXCEPTION 'native slot cleanup requires the original PostgreSQL primary' USING ERRCODE='55000';
    END IF;
    IF reservation.slot_state='pending' THEN
        RETURN;
    END IF;
    IF reservation.slot_state='provisioning' THEN
        RAISE EXCEPTION 'native slot provisioning outcome requires operator verification' USING ERRCODE='55000';
    END IF;
    LOOP
        SELECT * INTO slot FROM pg_replication_slots WHERE slot_name=reservation.slot_name;
        IF NOT FOUND THEN
            RETURN;
        END IF;
        IF slot.plugin IS DISTINCT FROM 'pgoutput' OR slot.datoid IS DISTINCT FROM reservation.database_oid
           OR slot.temporary OR slot.failover OR slot.synced THEN
            RAISE EXCEPTION 'native slot cleanup found a conflicting slot' USING ERRCODE='55000';
        END IF;
        BEGIN
            PERFORM pg_drop_replication_slot(reservation.slot_name);
            RETURN;
        EXCEPTION WHEN undefined_object THEN
            RETURN;
        WHEN object_in_use THEN
            IF clock_timestamp() >= deadline THEN
                RAISE;
            END IF;
        END;
        PERFORM pg_sleep(0.05);
    END LOOP;
END $$;
REVOKE ALL ON FUNCTION lake_replication.drop_native_slot(bigint) FROM PUBLIC;

-- CREATE SUBSCRIPTION calls this in the registration transaction before launch.
CREATE FUNCTION lake_replication.reserve_native_subscription(p_subscription_id bigint, p_worker name)
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    launch lake_replication.worker_launch_config%ROWTYPE;
    source lake_replication.sources%ROWTYPE;
    login_oid oid;
    pub_oid oid;
    pub_tables oid[];
BEGIN
    SELECT * INTO STRICT launch FROM lake_replication.worker_launch_config
    WHERE subscription_id=p_subscription_id FOR UPDATE;
    IF launch.publication_mode <> 'journaled' OR EXISTS (
        SELECT FROM lake_replication.relations WHERE subscription_id=p_subscription_id
    ) THEN
        RAISE EXCEPTION 'native reservation requires a new subscription' USING ERRCODE='55000';
    END IF;
    IF launch.slot_name !~ '^[a-z0-9_]{1,63}$' THEN
        RAISE EXCEPTION 'invalid native replication slot name' USING ERRCODE='22023';
    END IF;
    IF EXISTS (SELECT FROM pg_replication_slots WHERE slot_name=launch.slot_name::name)
       OR EXISTS (SELECT FROM lake_replication.worker_launch_config other
                  WHERE other.subscription_id<>p_subscription_id
                    AND other.source_database=launch.source_database
                    AND other.source_address=launch.source_address
                    AND other.slot_name=launch.slot_name) THEN
        RAISE EXCEPTION 'native subscription requires an unused replication slot name' USING ERRCODE='55000';
    END IF;
    SELECT src.* INTO STRICT source FROM lake_replication.sources src
    JOIN lake_replication.subscriptions sub USING(source_id)
    WHERE sub.subscription_id=p_subscription_id;
    SELECT oid INTO STRICT login_oid FROM pg_roles
    WHERE rolname=p_worker AND rolcanlogin AND NOT rolsuper AND NOT rolreplication
      AND NOT pg_has_role(oid, 'lake_replication_worker', 'MEMBER');
    IF pg_is_in_recovery() OR launch.source_database<>current_database()
       OR launch.destination_database<>current_database()
       OR launch.source_address<>launch.destination_address
       OR source.database_oid<>(SELECT oid FROM pg_database WHERE datname=current_database())
       OR source.system_identifier<>(pg_control_system()).system_identifier::numeric
       OR source.timeline<>(pg_control_checkpoint()).timeline_id
       OR octet_length(launch.destination_schema)>63 THEN
        RAISE EXCEPTION 'native subscription requires the local PostgreSQL primary and database' USING ERRCODE='55000';
    END IF;
    UPDATE lake_replication.native_publication_fence SET id=true WHERE id;
    SELECT oid INTO pub_oid FROM pg_publication WHERE pubname=launch.publication_name;
    pub_tables := lake_replication.native_publication_tables(pub_oid,launch.publication_name::name);
    IF coalesce(cardinality(pub_tables),0) NOT BETWEEN 1 AND 32 THEN
        RAISE EXCEPTION 'native subscription requires an explicit unfiltered publication of 1 to 32 tables with all operations enabled'
            USING ERRCODE='55000';
    END IF;
    INSERT INTO lake_replication.native_registration
        (subscription_id,target_schema,slot_name,publication,publication_oid,source_tables,generation,worker_oid,running,
         system_identifier,database_oid,timeline)
    VALUES (p_subscription_id,launch.destination_schema,launch.slot_name,launch.publication_name,
            pub_oid,pub_tables,launch.config_generation,login_oid,true,source.system_identifier,source.database_oid,source.timeline);
    UPDATE lake_replication.worker_launch_config SET publication_mode='native'
    WHERE subscription_id=p_subscription_id;
    INSERT INTO lake_replication.service_status(subscription_id,desired_state,state)
    VALUES (p_subscription_id,launch.desired_state,'starting')
    ON CONFLICT (subscription_id) DO NOTHING;
    EXECUTE format('GRANT USAGE ON SCHEMA lake_replication TO %I',p_worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION '
        'lake_replication.native_source_credentials(bigint,bigint), '
        'lake_replication.native_service_state(bigint,bigint), '
        'lake_replication.start_native_service(bigint,bigint,bigint), '
        'lake_replication.report_native_service_cycle(bigint,bigint), '
        'lake_replication.report_native_service_failure(bigint,bigint,text,bigint), '
        'lake_replication.report_native_service_stopped(bigint,bigint) TO %I',p_worker);
    -- The packaged controller installs this entry point after the migrations.
    IF to_regprocedure('lake_replication.prepare_native_worker(bigint,bigint)') IS NOT NULL THEN
        EXECUTE format('GRANT EXECUTE ON FUNCTION lake_replication.prepare_native_worker(bigint,bigint) TO %I',p_worker);
    END IF;

END $$;
REVOKE ALL ON FUNCTION lake_replication.reserve_native_subscription(bigint,name) FROM PUBLIC;

-- The launcher row is the lifecycle authority. Keep the worker's durable
-- reservation across stop and advance its generation on resume.
CREATE FUNCTION lake_replication.sync_native_launch_generation()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF NEW.publication_mode='native' THEN
        IF NEW.native_failure='buffer_limit' AND NEW.desired_state='running' THEN
            RAISE EXCEPTION 'disable native subscription and review transaction limits before retry'
                USING ERRCODE='55000';
        END IF;
        IF NEW.native_failure IN ('retry_exhausted','startup_failed') AND NEW.desired_state='running' THEN
            RAISE EXCEPTION 'disable native subscription and resolve worker failure before retry'
                USING ERRCODE='55000';
        END IF;
        IF NEW.native_failure IS NOT NULL AND NEW.desired_state='running' THEN
            RAISE EXCEPTION 'native subscription requires explicit rebuild: %', NEW.native_failure
                USING ERRCODE='55000';
        END IF;
        UPDATE lake_replication.native_registration
        SET generation=NEW.config_generation, running=NEW.desired_state='running'
        WHERE subscription_id=NEW.subscription_id;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'native launch requires a reservation' USING ERRCODE='55000';
        END IF;
        IF NEW.desired_state='stopped' AND OLD.desired_state='running' THEN
            -- Recoverable failures require an explicit stop before another generation can run.
            IF NEW.native_failure IN ('buffer_limit','retry_exhausted','startup_failed') THEN
                UPDATE lake_replication.worker_launch_config SET native_failure=NULL
                WHERE subscription_id=NEW.subscription_id;
            END IF;
            PERFORM lake_replication.report_service_stopped(NEW.subscription_id);
        END IF;
    END IF;
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION lake_replication.sync_native_launch_generation() FROM PUBLIC;
CREATE TRIGGER sync_native_launch_generation
AFTER UPDATE OF publication_mode,config_generation,desired_state
ON lake_replication.worker_launch_config
FOR EACH ROW EXECUTE FUNCTION lake_replication.sync_native_launch_generation();

-- pg_restore --disable-triggers bypasses claim_journal_target. Rebuild only
-- from restored regclass mappings in a stopped journal database. OIDs from
-- the source database must never be copied into this local registry.
CREATE FUNCTION lake_replication.rebuild_restored_journal_claims()
RETURNS bigint LANGUAGE plpgsql SECURITY INVOKER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    added bigint;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed'
       OR current_setting('session_replication_role') <> 'origin' THEN
        RAISE EXCEPTION 'journal claim restore requires READ COMMITTED and normal triggers' USING ERRCODE='55000';
    END IF;
    LOCK TABLE lake_replication.worker_launch_config, lake_replication.native_registration,
        lake_replication.subscriptions, lake_replication.relations,
        lake_replication.journal_target_ownership IN SHARE ROW EXCLUSIVE MODE NOWAIT;
    IF EXISTS (SELECT FROM lake_replication.worker_launch_config
               WHERE desired_state <> 'stopped' OR publication_mode <> 'journaled')
       OR EXISTS (SELECT FROM lake_replication.native_registration)
       OR EXISTS (SELECT FROM pg_stat_activity WHERE datname=current_database()
                  AND backend_type='lake_replication supervisor') THEN
        RAISE EXCEPTION 'journal claim restore requires stopped journal subscriptions only' USING ERRCODE='55000';
    END IF;
    IF EXISTS (
        SELECT FROM lake_replication.relations m
        LEFT JOIN lake_replication.subscriptions s USING (subscription_id)
        LEFT JOIN pg_class t ON t.oid=m.destination_relation
        WHERE m.destination_relation IS NOT NULL AND
              (s.subscription_id IS NULL OR t.oid IS NULL OR t.relkind NOT IN ('r','f')
               OR t.relpersistence <> 'p')
    ) OR EXISTS (
        SELECT FROM lake_replication.relations WHERE destination_relation IS NOT NULL
        GROUP BY destination_relation HAVING count(DISTINCT (subscription_id,remote_relation_id)) > 1
    ) OR EXISTS (
        SELECT FROM lake_replication.journal_target_ownership c
        WHERE NOT EXISTS (SELECT FROM lake_replication.relations m
            WHERE m.destination_relation=c.target_oid AND m.subscription_id=c.subscription_id
              AND m.remote_relation_id=c.remote_relation_id)
    ) THEN
        RAISE EXCEPTION 'invalid or conflicting restored journal target ownership' USING ERRCODE='55000';
    END IF;
    INSERT INTO lake_replication.journal_target_ownership(target_oid,subscription_id,remote_relation_id)
    SELECT DISTINCT destination_relation::oid, subscription_id, remote_relation_id
    FROM lake_replication.relations WHERE destination_relation IS NOT NULL
    ORDER BY 1,2,3 ON CONFLICT (target_oid) DO NOTHING;
    GET DIAGNOSTICS added = ROW_COUNT;
    PERFORM lake_replication.validate_runtime_state();
    RETURN added;
END $$;
REVOKE ALL ON FUNCTION lake_replication.rebuild_restored_journal_claims() FROM PUBLIC;

COMMIT;
