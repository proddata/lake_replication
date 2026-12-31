BEGIN;

ALTER TABLE lake_replication.native_registration ADD COLUMN control_namespace oid;
ALTER TABLE lake_replication.native_registration ADD COLUMN snapshot_mode text
    NOT NULL DEFAULT 'bounded' CHECK (snapshot_mode IN ('bounded','resumable'));
ALTER TABLE lake_replication.native_registration ADD COLUMN schema_evolution text
    NOT NULL DEFAULT 'strict' CHECK (schema_evolution IN ('strict','additive'));

-- The operator can invoke bound native lifecycle commands without inheriting
-- database-wide administrator access to source credentials.
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='lake_replication_native_operator') THEN
        CREATE ROLE lake_replication_native_operator NOLOGIN;
    END IF;
END $$;
GRANT USAGE ON SCHEMA lake_replication TO lake_replication_native_operator;

-- Provider-controlled delegations. No secrets or dump/restore of cluster OIDs.
CREATE TABLE lake_replication.native_delegations (
    operator_oid oid NOT NULL,
    worker_oid oid PRIMARY KEY,
    source_login oid NOT NULL,
    publication_oid oid NOT NULL,
    target_namespace oid NOT NULL,
    credential_file text NOT NULL CHECK (credential_file LIKE '/%')
);
REVOKE ALL ON lake_replication.native_delegations FROM PUBLIC;
ALTER TABLE lake_replication.native_registration
    ADD COLUMN native_sql_source boolean NOT NULL DEFAULT false;

-- SQL-managed credentials are local runtime state, never configuration dump
-- inputs. RLS also keeps pg_read_all_data from reading worker passwords.
CREATE TABLE lake_replication.native_worker_credentials (
    worker_oid oid PRIMARY KEY,
    worker_name name NOT NULL,
    administrator oid NOT NULL,
    UNIQUE (administrator,worker_name),
    source_oid oid,
    source_name name,
    source_secret text CHECK (octet_length(source_secret) BETWEEN 1 AND 4000),
    CHECK (num_nonnulls(source_oid,source_name,source_secret) IN (0,3)),
    login_password text NOT NULL CHECK (octet_length(login_password) BETWEEN 1 AND 4000)
);
REVOKE ALL ON lake_replication.native_worker_credentials FROM PUBLIC;
ALTER TABLE lake_replication.native_worker_credentials ENABLE ROW LEVEL SECURITY;
CREATE FUNCTION lake_replication.native_admin_worker(p_worker name)
RETURNS oid LANGUAGE plpgsql STABLE SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    login oid;
BEGIN
    SELECT w.oid INTO login FROM pg_roles w
    WHERE w.rolname=p_worker AND w.oid<>session_user::regrole::oid
      AND lake_replication.native_login_authorized(session_user::regrole::oid,w.oid);
    IF login IS NULL THEN
        RAISE EXCEPTION 'native worker requires an unprivileged login administered by the current login'
            USING ERRCODE='42501';
    END IF;
    RETURN login;
END $$;
REVOKE ALL ON FUNCTION lake_replication.native_admin_worker(name) FROM PUBLIC;

CREATE FUNCTION lake_replication.set_native_worker_credentials(p_worker name,p_password text)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    login oid := lake_replication.native_admin_worker(p_worker);
BEGIN
    IF p_password IS NULL OR octet_length(p_password) NOT BETWEEN 1 AND 4000 THEN
        RAISE EXCEPTION 'invalid native worker password length' USING ERRCODE='22023';
    END IF;
    INSERT INTO lake_replication.native_worker_credentials AS c
        (worker_oid,worker_name,administrator,login_password)
    VALUES (login,p_worker,session_user::regrole::oid,p_password)
    ON CONFLICT (worker_oid) DO UPDATE SET login_password=EXCLUDED.login_password,worker_name=p_worker
    WHERE c.administrator=session_user::regrole::oid;
    IF NOT FOUND THEN RAISE EXCEPTION 'worker credential owner mismatch' USING ERRCODE='42501'; END IF;
    IF EXISTS (SELECT FROM lake_replication.native_registration r JOIN lake_replication.worker_launch_config l
        USING (subscription_id) WHERE r.worker_oid=login AND
        (r.running OR l.desired_state <> 'stopped' OR NOT l.native_sql_login OR r.operator_oid IS DISTINCT FROM session_user::regrole::oid)) THEN
        RAISE EXCEPTION 'credential rotation requires a stopped SQL-managed subscription' USING ERRCODE='55000';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.set_native_worker_credentials(name,text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.set_native_worker_credentials(name,text) TO lake_replication_admin;

CREATE FUNCTION lake_replication.clear_native_worker_credentials(p_worker name)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    login oid;
BEGIN
    DELETE FROM lake_replication.native_worker_credentials
    WHERE worker_name=p_worker AND administrator=session_user::regrole::oid
    RETURNING worker_oid INTO login;
    IF NOT FOUND THEN RAISE EXCEPTION 'worker credential owner mismatch' USING ERRCODE='42501'; END IF;
    IF EXISTS (SELECT FROM lake_replication.native_registration WHERE worker_oid=login) THEN
        RAISE EXCEPTION 'drop the native subscription before clearing worker credentials' USING ERRCODE='55000';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.clear_native_worker_credentials(name) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.clear_native_worker_credentials(name) TO lake_replication_admin;

-- Only a utility hook that already checked the invoker may enter these
-- operations. In particular SQL callers cannot invoke slot removal inside
-- an arbitrary transaction or bypass invoker-rights source discovery.
CREATE FUNCTION lake_replication.native_admin_action()
RETURNS text LANGUAGE C VOLATILE AS 'MODULE_PATHNAME','lake_replication_native_admin_action';
REVOKE ALL ON FUNCTION lake_replication.native_admin_action() FROM PUBLIC;

-- Keep the local replication password in the same non-dumped, worker-bound
-- row as the destination password. Rotation cannot switch an existing source.
CREATE FUNCTION lake_replication.set_native_source_credentials(p_worker name,p_source name,p_password text)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    login oid := lake_replication.native_admin_worker(p_worker);
    src oid;
    previous oid;
BEGIN
    IF p_password IS NULL OR octet_length(p_password) NOT BETWEEN 1 AND 4000 THEN
        RAISE EXCEPTION 'invalid native source password length' USING ERRCODE='22023';
    END IF;
    SELECT oid INTO src FROM pg_roles
    WHERE rolname=p_source AND rolcanlogin AND rolreplication AND NOT rolsuper;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'local source requires a non-superuser replication login' USING ERRCODE='42501';
    END IF;
    SELECT source_oid INTO previous FROM lake_replication.native_worker_credentials
    WHERE worker_oid=login AND worker_name=p_worker AND administrator=session_user::regrole::oid FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'register worker credentials first' USING ERRCODE='42501';
    END IF;
    IF EXISTS (SELECT FROM lake_replication.native_registration r
        LEFT JOIN lake_replication.worker_launch_config l USING (subscription_id)
        LEFT JOIN lake_replication.source_connections c USING (subscription_id)
        WHERE r.worker_oid=login AND (r.running OR l.desired_state IS DISTINCT FROM 'stopped' OR NOT l.native_sql_login
            OR NOT r.native_sql_source OR r.operator_oid IS DISTINCT FROM session_user::regrole::oid
            OR previous IS DISTINCT FROM src OR c.source_user IS DISTINCT FROM p_source::text)) THEN
        RAISE EXCEPTION 'source rotation requires a stopped subscription and the original source' USING ERRCODE='55000';
    END IF;
    UPDATE lake_replication.native_worker_credentials
    SET source_oid=src,source_name=p_source,source_secret=p_password WHERE worker_oid=login;
END $$;
REVOKE ALL ON FUNCTION lake_replication.set_native_source_credentials(name,name,text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.set_native_source_credentials(name,name,text) TO lake_replication_admin;

CREATE FUNCTION lake_replication.local_source_login(p_worker name)
RETURNS TABLE(login name,secret text) LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF lake_replication.native_admin_action() IS DISTINCT FROM 'discover' THEN
        RAISE EXCEPTION 'source discovery requires CREATE SUBSCRIPTION' USING ERRCODE='42501';
    END IF;
    RETURN QUERY SELECT s.rolname,c.source_secret FROM lake_replication.native_worker_credentials c
    JOIN pg_roles s ON s.oid=c.source_oid AND s.rolname=c.source_name
    WHERE c.worker_oid=lake_replication.native_admin_worker(p_worker) AND c.worker_name=p_worker
        AND c.administrator=session_user::regrole::oid AND s.rolcanlogin AND s.rolreplication AND NOT s.rolsuper
    FOR SHARE OF c;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'local source credentials unavailable' USING ERRCODE='42501';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.local_source_login(name) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.local_source_login(name) TO lake_replication_admin;

CREATE OR REPLACE FUNCTION lake_replication.native_source_credentials(p_subscription_id bigint,p_generation bigint)
RETURNS TABLE(source_user text, source_password text, tls_mode text, tls_rootcert text, tls_hostname text)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE tls text[];
BEGIN
    IF NOT lake_replication.native_control_admitted(p_subscription_id,p_generation) THEN
        RAISE EXCEPTION 'native worker credential admission failed' USING ERRCODE='42501';
    END IF;
    IF EXISTS (SELECT FROM lake_replication.native_registration
               WHERE subscription_id=p_subscription_id AND native_sql_source) THEN
        RETURN QUERY SELECT s.rolname::text,c.source_secret,'disable'::text,''::text,'127.0.0.1'::text
        FROM lake_replication.native_registration r
        JOIN lake_replication.native_worker_credentials c USING (worker_oid)
        JOIN pg_roles s ON s.oid=c.source_oid AND s.rolname=c.source_name
        WHERE r.subscription_id=p_subscription_id AND r.operator_oid=c.administrator
            AND s.rolcanlogin AND s.rolreplication AND NOT s.rolsuper;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'local source credentials unavailable' USING ERRCODE='42501';
        END IF;
        RETURN;
    END IF;
    tls := lake_replication.read_source_tls_policy(p_subscription_id);
    RETURN QUERY SELECT connection.source_user,connection.source_password,tls[1],tls[2],tls[3]
    FROM lake_replication.source_connections AS connection
    WHERE connection.subscription_id=p_subscription_id;
END $$;

-- The original journal helpers use unqualified table names.
ALTER FUNCTION lake_replication.create_subscription(numeric,oid,bigint,name,name,text[])
    SET search_path=pg_catalog,lake_replication,pg_temp;
ALTER FUNCTION lake_replication.request_service_stop(bigint)
    SET search_path=pg_catalog,lake_replication,pg_temp;

CREATE FUNCTION lake_replication.register_delegated_native(
    p_subscription name, p_slot name, p_publication name, p_worker name,
    p_source name, p_target name, p_file text, p_mode text,
    p_system numeric, p_database oid, p_timeline bigint, p_address text
) RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    id bigint;
    binding lake_replication.native_delegations%ROWTYPE;
BEGIN
    IF lake_replication.native_admin_action() IS DISTINCT FROM 'create' THEN
        RAISE EXCEPTION 'native registration requires CREATE SUBSCRIPTION' USING ERRCODE='42501';
    END IF;
    IF p_file IS NULL THEN
        SELECT c.administrator,c.worker_oid,src.oid,p.oid,n.oid,NULL::text INTO binding
        FROM lake_replication.native_worker_credentials c
        JOIN pg_roles src ON src.rolname=p_source
        JOIN pg_publication p ON p.pubname=p_publication
        JOIN pg_namespace n ON n.nspname=p_target
        WHERE c.worker_oid=lake_replication.native_admin_worker(p_worker)
          AND c.administrator=session_user::regrole::oid AND c.worker_name=p_worker
          AND src.rolcanlogin AND src.rolreplication AND NOT src.rolsuper
          AND pg_has_role(session_user,p.pubowner,'USAGE')
          AND pg_has_role(session_user,n.nspowner,'USAGE')
          AND NOT EXISTS (SELECT FROM pg_publication_rel pr JOIN pg_class t ON t.oid=pr.prrelid
              WHERE pr.prpubid=p.oid AND (NOT pg_has_role(session_user,t.relowner,'USAGE')
                OR NOT has_table_privilege(c.worker_oid,t.oid,'SELECT')
                OR NOT has_schema_privilege(c.worker_oid,t.relnamespace,'USAGE')))
        FOR SHARE OF c;
    ELSE
        SELECT d.* INTO binding FROM lake_replication.native_delegations d
        JOIN pg_roles w ON w.oid=d.worker_oid AND w.rolname=p_worker
        JOIN pg_roles src ON src.oid=d.source_login AND src.rolname=p_source
        JOIN pg_publication p ON p.oid=d.publication_oid AND p.pubname=p_publication
        JOIN pg_namespace n ON n.oid=d.target_namespace AND n.nspname=p_target
        WHERE d.operator_oid=session_user::regrole::oid AND d.credential_file=p_file
          AND src.rolcanlogin AND src.rolreplication AND NOT src.rolsuper
          AND NOT pg_has_role(w.oid,'lake_replication_admin','MEMBER')
          AND NOT pg_has_role(w.oid,'lake_replication_native_operator','MEMBER')
          AND d.operator_oid<>src.oid AND d.operator_oid<>w.oid
          AND octet_length(p_target::text)>0
        FOR SHARE OF d;
    END IF;
    IF NOT FOUND OR p_address IS DISTINCT FROM '127.0.0.1:'||current_setting('port') THEN
        IF p_file IS NULL THEN
            RAISE EXCEPTION 'native registration requires local source, owned objects and authorized worker credentials'
                USING ERRCODE='42501';
        END IF;
        RAISE EXCEPTION 'native subscription has no matching provider delegation' USING ERRCODE='42501';
    END IF;
    id := lake_replication.create_subscription(p_system,p_database,p_timeline,p_subscription,p_slot,
                                                ARRAY[p_publication::text]);
    INSERT INTO lake_replication.worker_launch_config
        (subscription_id,slot_name,publication_name,source_database,destination_database,source_address,
         destination_address,destination_schema,credential_file,create_slot,desired_state,
         origin_system_identifier,origin_database_oid)
    VALUES (id,p_slot,p_publication,current_database(),current_database(),p_address,p_address,p_target,
            binding.credential_file,true,'running',lake_replication.destination_system_identifier(),
            (SELECT oid FROM pg_database WHERE datname=current_database()));
    PERFORM lake_replication.reserve_native_subscription(id,p_worker);
    IF p_file IS NULL THEN
        UPDATE lake_replication.worker_launch_config SET native_sql_login=true WHERE subscription_id=id;
    END IF;
    UPDATE lake_replication.native_registration SET snapshot_mode=p_mode,operator_oid=binding.operator_oid
    WHERE subscription_id=id AND worker_oid=binding.worker_oid AND publication_oid=binding.publication_oid
      AND target_namespace=binding.target_namespace;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native delegation changed during registration' USING ERRCODE='55000';
    END IF;
    INSERT INTO lake_replication.pending_cleanup(subscription_id,source_slot_name) VALUES (id,p_slot);
    RETURN id;
END $$;
REVOKE ALL ON FUNCTION lake_replication.register_delegated_native(name,name,name,name,name,name,text,text,numeric,oid,bigint,text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.register_delegated_native(name,name,name,name,name,name,text,text,numeric,oid,bigint,text)
    TO lake_replication_admin,lake_replication_native_operator;

CREATE FUNCTION lake_replication.select_native_additive_schema_evolution(p_id bigint)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF lake_replication.native_admin_action() IS DISTINCT FROM 'schema_evolution' THEN
        RAISE EXCEPTION 'native schema evolution selection requires CREATE SUBSCRIPTION' USING ERRCODE='42501';
    END IF;
    UPDATE lake_replication.native_registration
    SET schema_evolution='additive'
    WHERE subscription_id=p_id AND operator_oid=session_user::regrole::oid
      AND slot_state='pending' AND control_namespace IS NULL AND schema_evolution='strict';
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native schema evolution selection requires a fresh registration' USING ERRCODE='55000';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.select_native_additive_schema_evolution(bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.select_native_additive_schema_evolution(bigint)
    TO lake_replication_admin,lake_replication_native_operator;

CREATE FUNCTION lake_replication.store_delegated_native_source(
    p_id bigint,p_conninfo text,p_user text,p_password text
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF lake_replication.native_admin_action() IS DISTINCT FROM 'store' OR NOT (EXISTS (
        SELECT FROM lake_replication.native_registration r JOIN lake_replication.worker_launch_config l USING (subscription_id)
        WHERE r.subscription_id=p_id AND r.operator_oid=session_user::regrole::oid AND l.native_sql_login
          AND r.slot_state='pending' AND pg_has_role(session_user,'lake_replication_admin','USAGE')
    ) OR EXISTS (
        SELECT FROM lake_replication.native_registration n
        JOIN lake_replication.native_delegations d USING (operator_oid,worker_oid,publication_oid,target_namespace)
        JOIN pg_roles src ON src.oid=d.source_login AND src.rolname=p_user
        WHERE n.subscription_id=p_id AND n.operator_oid=session_user::regrole::oid AND n.slot_state='pending'
    )) THEN
        RAISE EXCEPTION 'source credentials require the delegated CREATE command' USING ERRCODE='42501';
    END IF;
    IF p_conninfo IS NULL THEN
        UPDATE lake_replication.native_registration r SET native_sql_source=true
        FROM lake_replication.native_worker_credentials c
        WHERE r.subscription_id=p_id AND r.worker_oid=c.worker_oid
          AND c.administrator=r.operator_oid AND c.source_name=p_user AND c.source_secret IS NOT NULL;
        IF NOT FOUND OR p_password IS NOT NULL THEN
            RAISE EXCEPTION 'local source identity mismatch' USING ERRCODE='42501';
        END IF;
        p_conninfo := 'host=127.0.0.1 sslmode=disable';
    END IF;
    INSERT INTO lake_replication.source_connections(subscription_id,conninfo,source_user,source_password)
    VALUES (p_id,p_conninfo,p_user,p_password);
END $$;
REVOKE ALL ON FUNCTION lake_replication.store_delegated_native_source(bigint,text,text,text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.store_delegated_native_source(bigint,text,text,text)
    TO lake_replication_admin,lake_replication_native_operator;

CREATE FUNCTION lake_replication.admin_subscription_id(p_name name)
RETURNS bigint LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT s.subscription_id FROM lake_replication.subscriptions s
    LEFT JOIN lake_replication.native_registration n USING (subscription_id)
    WHERE s.subscription_name=p_name AND
        (n.operator_oid=session_user::regrole::oid OR pg_has_role(session_user,'lake_replication_admin','USAGE'))
$$;
REVOKE ALL ON FUNCTION lake_replication.admin_subscription_id(name) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.admin_subscription_id(name) TO lake_replication_admin,lake_replication_native_operator;

CREATE FUNCTION lake_replication.manage_delegated_native(p_id bigint)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    action text := lake_replication.native_admin_action();
BEGIN
    IF action IS NULL OR action NOT IN ('enable','disable','drop') THEN
        RAISE EXCEPTION 'native lifecycle operation requires subscription DDL' USING ERRCODE='42501';
    END IF;
    IF NOT EXISTS (SELECT FROM lake_replication.native_registration WHERE subscription_id=p_id) THEN
        RAISE EXCEPTION 'missing native registration' USING ERRCODE='42501';
    END IF;
    PERFORM FROM lake_replication.native_registration r
    JOIN lake_replication.worker_launch_config l USING (subscription_id)
    WHERE r.subscription_id=p_id AND l.native_sql_login AND l.publication_mode='native'
      AND pg_has_role(session_user,'lake_replication_admin','USAGE')
      AND lake_replication.worker_binding_matches(p_id);
    IF NOT FOUND THEN
        PERFORM FROM lake_replication.native_registration r
        JOIN lake_replication.native_delegations d USING (operator_oid,worker_oid,publication_oid,target_namespace)
        JOIN lake_replication.worker_launch_config l USING (subscription_id)
        JOIN lake_replication.source_connections c USING (subscription_id)
        JOIN pg_roles src ON src.oid=d.source_login AND src.rolname=c.source_user
        WHERE r.subscription_id=p_id AND r.operator_oid=session_user::regrole::oid
          AND l.publication_mode='native' AND l.credential_file=d.credential_file
          AND lake_replication.worker_binding_matches(p_id)
        FOR SHARE OF d;
    END IF;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native lifecycle has no matching provider delegation' USING ERRCODE='42501';
    END IF;
    IF action='enable' THEN
        IF EXISTS (SELECT FROM lake_replication.native_registration r
            JOIN lake_replication.worker_launch_config l USING (subscription_id)
            WHERE r.subscription_id=p_id AND l.native_sql_login
              AND NOT lake_replication.native_login_authorized(r.operator_oid,r.worker_oid)) THEN
            RAISE EXCEPTION 'restore the original administrator and worker grants before enabling'
                USING ERRCODE='42501';
        END IF;
        UPDATE lake_replication.worker_launch_config SET desired_state='running',
            config_generation=config_generation+CASE WHEN desired_state='stopped' THEN 1 ELSE 0 END
        WHERE subscription_id=p_id AND publication_mode='native';
    ELSE
        PERFORM lake_replication.request_service_stop(p_id);
        IF action='disable' THEN
            UPDATE lake_replication.worker_launch_config SET desired_state='stopped'
            WHERE subscription_id=p_id AND publication_mode='native';
        ELSE
            DELETE FROM lake_replication.worker_launch_config WHERE subscription_id=p_id AND publication_mode='native';
            IF NOT FOUND THEN RAISE EXCEPTION 'missing native launch' USING ERRCODE='55000'; END IF;
            PERFORM lake_replication.drop_native_slot(p_id);
            DELETE FROM lake_replication.pending_cleanup WHERE subscription_id=p_id;
            DELETE FROM lake_replication.source_connections WHERE subscription_id=p_id;
            DELETE FROM lake_replication.checkpoints WHERE subscription_id=p_id;
            DELETE FROM lake_replication.subscriptions WHERE subscription_id=p_id;
        END IF;
    END IF;
    IF NOT FOUND THEN RAISE EXCEPTION 'missing native subscription' USING ERRCODE='55000'; END IF;
    RETURN true;
END $$;
REVOKE ALL ON FUNCTION lake_replication.manage_delegated_native(bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.manage_delegated_native(bigint) TO lake_replication_admin,lake_replication_native_operator;

-- Only a new, pending registration may opt in. Validate the whole publication
-- before the launcher can provision a slot. Admission repeats the layout
-- checks under the live source guard.
CREATE FUNCTION lake_replication.check_native_snapshot_selection()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF NEW.snapshot_mode IS NOT DISTINCT FROM OLD.snapshot_mode THEN RETURN NEW; END IF;
    IF OLD.snapshot_mode<>'bounded' OR NEW.snapshot_mode<>'resumable'
       OR OLD.slot_state<>'pending' OR OLD.control_namespace IS NOT NULL
       OR NEW.target_namespace IS NULL THEN
        RAISE EXCEPTION 'native snapshot selection requires a fresh registration and existing target schema'
            USING ERRCODE='55000';
    END IF;
    IF EXISTS (
        SELECT FROM lake_replication.inspect_native_snapshot_schema(NEW.publication::text) i
        WHERE cardinality(i.table_issues)>0 OR i.column_issues<>'{}'::jsonb
           OR NOT EXISTS (SELECT FROM lake_replication.native_snapshot_source_definition(i.source_oid))
    ) THEN
        RAISE EXCEPTION 'source publication is outside the resumable snapshot subset' USING ERRCODE='22023';
    END IF;
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION lake_replication.check_native_snapshot_selection() FROM PUBLIC;
CREATE TRIGGER check_native_snapshot_selection BEFORE UPDATE OF snapshot_mode
ON lake_replication.native_registration FOR EACH ROW
EXECUTE FUNCTION lake_replication.check_native_snapshot_selection();

ALTER TABLE lake_replication.native_registration ADD COLUMN publication_strategy text
    NOT NULL DEFAULT 'ordered' CHECK (publication_strategy IN ('ordered','grouped')),
    ADD CHECK (schema_evolution='strict' OR publication_strategy='ordered');

ALTER TABLE lake_replication.native_registration
    ADD COLUMN cdc_buffer_bytes integer NOT NULL DEFAULT 8388608
        CHECK (cdc_buffer_bytes BETWEEN 1 AND 8388608),
    ADD COLUMN wal_warning_bytes bigint CHECK (wal_warning_bytes > 0),
    ADD COLUMN wal_critical_bytes bigint CHECK (wal_critical_bytes > 0),
    ADD CONSTRAINT native_wal_threshold_order CHECK (wal_warning_bytes < wal_critical_bytes);

-- Keep the exact identities even after native_registration is deleted. An
-- abandoned filesystem claim can outlive its subscription and control schema.
CREATE TABLE lake_replication.native_spill_generations (
    subscription_id bigint NOT NULL,
    generation bigint NOT NULL CHECK (generation > 0),
    stream_id uuid NOT NULL,
    system_identifier numeric(20,0) NOT NULL,
    database_oid oid NOT NULL,
    timeline bigint NOT NULL,
    obsolete boolean NOT NULL,
    spill_settings jsonb,
    cleanup_pending boolean NOT NULL DEFAULT false,
    cleanup_attempt_at timestamptz,
    CHECK (NOT cleanup_pending OR (obsolete AND spill_settings IS NOT NULL)),
    PRIMARY KEY (subscription_id,generation)
);
REVOKE ALL ON lake_replication.native_spill_generations FROM PUBLIC;
INSERT INTO lake_replication.native_spill_generations
    (subscription_id,generation,stream_id,system_identifier,database_oid,timeline,obsolete)
SELECT subscription_id,generation,gen_random_uuid(),system_identifier,database_oid,timeline,NOT running
FROM lake_replication.native_registration;

CREATE FUNCTION lake_replication.track_native_spill_generation()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    previous lake_replication.native_spill_generations%ROWTYPE;
    stream uuid;
BEGIN
    IF TG_OP='INSERT' THEN
        IF EXISTS (SELECT FROM lake_replication.native_spill_generations WHERE subscription_id=NEW.subscription_id) THEN
            RAISE EXCEPTION 'native spill subscription identity has already been used' USING ERRCODE='55000';
        END IF;
        stream := gen_random_uuid();
    ELSE
        IF TG_OP='UPDATE' THEN
            IF NEW.generation < OLD.generation
               OR (NEW.generation=OLD.generation AND NEW.running AND NOT OLD.running) THEN
                RAISE EXCEPTION 'native spill generations must advance before restart' USING ERRCODE='55000';
            END IF;
            IF NEW.generation=OLD.generation AND NEW.running=OLD.running THEN
                RETURN NULL;
            END IF;
        END IF;

        UPDATE lake_replication.native_spill_generations SET obsolete=true
        WHERE subscription_id=OLD.subscription_id AND generation=OLD.generation
        RETURNING * INTO STRICT previous;
        IF TG_OP='DELETE' THEN
            UPDATE lake_replication.native_spill_generations
                SET cleanup_pending=true
                WHERE subscription_id=OLD.subscription_id AND stream_id=previous.stream_id
                  AND obsolete AND spill_settings IS NOT NULL;
            RETURN NULL;
        END IF;
        IF NEW.generation=OLD.generation THEN
            RETURN NULL;
        END IF;
        stream := previous.stream_id;
    END IF;

    INSERT INTO lake_replication.native_spill_generations
        (subscription_id,generation,stream_id,system_identifier,database_oid,timeline,obsolete)
    VALUES (NEW.subscription_id,NEW.generation,stream,NEW.system_identifier,NEW.database_oid,NEW.timeline,NOT NEW.running);
    RETURN NULL;
END $$;
REVOKE ALL ON FUNCTION lake_replication.track_native_spill_generation() FROM PUBLIC;
CREATE TRIGGER track_native_spill_generation
AFTER INSERT OR UPDATE OF generation,running OR DELETE ON lake_replication.native_registration
FOR EACH ROW EXECUTE FUNCTION lake_replication.track_native_spill_generation();

CREATE FUNCTION lake_replication.native_spill_owner(p_subscription bigint, p_generation bigint)
RETURNS TABLE(system_identifier text,database_oid text,subscription_id bigint,stream_id uuid,generation bigint)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM lake_replication.assert_native_worker(p_subscription,p_generation);
    RETURN QUERY
        SELECT g.system_identifier::text,g.database_oid::text,g.subscription_id,g.stream_id,g.generation
        FROM lake_replication.native_spill_generations g
        JOIN lake_replication.native_registration n USING (subscription_id,generation,system_identifier,database_oid,timeline)
        JOIN pg_namespace ns ON ns.oid=n.control_namespace
        WHERE g.subscription_id=p_subscription AND g.generation=p_generation AND NOT g.obsolete
          AND n.slot_state='ready' AND ns.nspname='lake_direct_' || p_subscription
          AND ns.nspowner=current_user::regrole::oid
        FOR SHARE OF g NOWAIT;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native spill owner has no current managed control' USING ERRCODE='42501';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.native_spill_owner(bigint,bigint) FROM PUBLIC;

CREATE FUNCTION lake_replication.native_spill_obsolete_owner(p_subscription bigint, p_generation bigint)
RETURNS TABLE(system_identifier text,database_oid text,subscription_id bigint,stream_id uuid,generation bigint)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF pg_is_in_recovery() THEN
        RAISE EXCEPTION 'native spill reconciliation requires a PostgreSQL primary' USING ERRCODE='55000';
    END IF;
    RETURN QUERY
        SELECT g.system_identifier::text,g.database_oid::text,g.subscription_id,g.stream_id,g.generation
        FROM lake_replication.native_spill_generations g
        WHERE g.subscription_id=p_subscription AND g.generation=p_generation AND g.obsolete
          AND g.system_identifier=(pg_control_system()).system_identifier::numeric
          AND g.database_oid=(SELECT oid FROM pg_database WHERE datname=current_database())
          AND g.timeline=(pg_control_checkpoint()).timeline_id
        FOR SHARE OF g NOWAIT;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native spill owner is not a known obsolete local generation' USING ERRCODE='42501';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.native_spill_obsolete_owner(bigint,bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.native_spill_obsolete_owner(bigint,bigint) TO lake_replication_admin;

-- A supervisor pins the exact owner-selected JSON only after checking both
-- directory descriptors and their registry binding. Workers cannot choose the
-- cleanup path. A changed selector requires a new launch generation.
CREATE FUNCTION lake_replication.pin_native_spill_settings(p_subscription bigint,p_generation bigint,p_settings jsonb)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    scope name := 'lake_direct_' || p_subscription;
    selected jsonb;
BEGIN
    PERFORM FROM lake_replication.native_spill_owner(p_subscription,p_generation);
    PERFORM FROM pg_namespace n JOIN pg_proc p ON p.pronamespace=n.oid
        WHERE n.nspname=scope AND n.nspowner=current_user::regrole::oid
          AND p.proname='stream_settings' AND p.proowner=n.nspowner
          AND p.pronargs=0 AND p.prokind='f' AND NOT p.proretset AND p.prorettype='jsonb'::regtype
          AND has_function_privilege(session_user,p.oid,'EXECUTE');
    IF NOT FOUND THEN
        RAISE EXCEPTION 'no authorized native spill selector' USING ERRCODE='42501';
    END IF;
    EXECUTE format('SELECT %I.stream_settings()',scope) INTO STRICT selected;
    IF selected IS DISTINCT FROM p_settings OR jsonb_typeof(selected) IS DISTINCT FROM 'object' THEN
        RAISE EXCEPTION 'native spill settings do not match the selector' USING ERRCODE='42501';
    END IF;
    UPDATE lake_replication.native_spill_generations
        SET spill_settings=selected
        WHERE subscription_id=p_subscription AND generation=p_generation AND NOT obsolete
          AND (spill_settings IS NULL OR spill_settings=selected);
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native spill settings changed within a generation' USING ERRCODE='55000';
    END IF;
    RETURN true;
END $$;
REVOKE ALL ON FUNCTION lake_replication.pin_native_spill_settings(bigint,bigint,jsonb) FROM PUBLIC;

-- Only the database launcher consumes the queue. An uncommitted DELETE is
-- invisible to it. Never authorize filesystem work from a restored foreign
-- identity, a standby, a stopped subscription, or a still-live registration.
CREATE INDEX native_spill_cleanup_queue ON lake_replication.native_spill_generations
    (cleanup_attempt_at NULLS FIRST,subscription_id,generation) WHERE cleanup_pending;

CREATE FUNCTION lake_replication.native_spill_cleanup_pending()
RETURNS boolean LANGUAGE sql VOLATILE SET search_path=pg_catalog,pg_temp AS $$
    SELECT NOT pg_is_in_recovery() AND EXISTS (
        SELECT FROM lake_replication.native_spill_generations g WHERE g.cleanup_pending
        AND (g.cleanup_attempt_at IS NULL OR g.cleanup_attempt_at < clock_timestamp()-interval '5 seconds')
        AND g.system_identifier=(pg_control_system()).system_identifier::numeric
        AND g.database_oid=(SELECT oid FROM pg_database WHERE datname=current_database())
        AND g.timeline=(pg_control_checkpoint()).timeline_id)
$$;
REVOKE ALL ON FUNCTION lake_replication.native_spill_cleanup_pending() FROM PUBLIC;

CREATE FUNCTION lake_replication.next_native_spill_cleanup()
RETURNS TABLE(system_identifier text,database_oid text,subscription_id text,stream_id text,generation text,
              root text,registry text,root_device text,root_inode text,registry_device text,registry_inode text,
              subscription_bytes text,filesystem_bytes text,min_free_bytes text,extent_bytes text,step_bytes text)
LANGUAGE sql VOLATILE SET search_path=pg_catalog,pg_temp AS $$
    WITH candidate AS (
        SELECT g.subscription_id,g.generation
        FROM lake_replication.native_spill_generations g
        WHERE g.cleanup_pending AND g.obsolete AND NOT pg_is_in_recovery()
          AND (g.cleanup_attempt_at IS NULL OR g.cleanup_attempt_at < clock_timestamp()-interval '5 seconds')
          AND g.system_identifier=(pg_control_system()).system_identifier::numeric
          AND g.database_oid=(SELECT oid FROM pg_database WHERE datname=current_database())
          AND g.timeline=(pg_control_checkpoint()).timeline_id
          AND NOT EXISTS (SELECT FROM lake_replication.native_registration n WHERE n.subscription_id=g.subscription_id)
          AND NOT EXISTS (SELECT FROM lake_replication.subscriptions s WHERE s.subscription_id=g.subscription_id)
        ORDER BY g.cleanup_attempt_at NULLS FIRST,g.subscription_id,g.generation
        LIMIT 1 FOR UPDATE OF g SKIP LOCKED
    ), claimed AS (
        UPDATE lake_replication.native_spill_generations g SET cleanup_attempt_at=clock_timestamp()
        FROM candidate c WHERE (g.subscription_id,g.generation)=(c.subscription_id,c.generation)
        RETURNING g.*,g.spill_settings AS v
    )
    SELECT c.system_identifier::text,c.database_oid::text,c.subscription_id::text,c.stream_id::text,c.generation::text,
        v->>'root',v->>'registry',v->>'root_device',v->>'root_inode',v->>'registry_device',v->>'registry_inode',
        coalesce(v->>'subscription_bytes','268435456'),coalesce(v->>'filesystem_bytes','1073741824'),
        coalesce(v->>'min_free_bytes','67108864'),coalesce(v->>'extent_bytes','16777216'),v->>'step_bytes'
    FROM claimed c
$$;
REVOKE ALL ON FUNCTION lake_replication.next_native_spill_cleanup() FROM PUBLIC;

CREATE FUNCTION lake_replication.finish_native_spill_cleanup(p_subscription bigint,p_generation bigint,p_stream uuid)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    UPDATE lake_replication.native_spill_generations g
        SET spill_settings=NULL,cleanup_pending=false,cleanup_attempt_at=NULL
        WHERE g.subscription_id=p_subscription AND g.generation=p_generation AND g.stream_id=p_stream
          AND g.obsolete AND g.cleanup_pending AND g.cleanup_attempt_at IS NOT NULL AND NOT pg_is_in_recovery()
          AND g.system_identifier=(pg_control_system()).system_identifier::numeric
          AND g.database_oid=(SELECT oid FROM pg_database WHERE datname=current_database())
          AND g.timeline=(pg_control_checkpoint()).timeline_id
          AND NOT EXISTS (SELECT FROM lake_replication.native_registration n WHERE n.subscription_id=g.subscription_id)
          AND NOT EXISTS (SELECT FROM lake_replication.subscriptions s WHERE s.subscription_id=g.subscription_id);
    IF NOT FOUND THEN
        RETURN false;
    END IF;
    -- Retain the newest identity to prohibit subscription ID reuse. Never
    -- prune a generation for which no trusted cleanup path was recorded.
    DELETE FROM lake_replication.native_spill_generations g
        WHERE g.subscription_id=p_subscription AND g.generation=p_generation AND g.stream_id=p_stream
          AND EXISTS (SELECT FROM lake_replication.native_spill_generations newer
                      WHERE newer.subscription_id=p_subscription AND newer.stream_id=p_stream
                        AND newer.generation>p_generation);
    RETURN true;
END $$;
REVOKE ALL ON FUNCTION lake_replication.finish_native_spill_cleanup(bigint,bigint,uuid) FROM PUBLIC;

CREATE TABLE lake_replication.native_resource_limits (
    id boolean PRIMARY KEY CHECK (id),
    max_running_subscriptions integer CHECK (max_running_subscriptions >= 0),
    max_total_cdc_buffer_bytes bigint CHECK (max_total_cdc_buffer_bytes >= 0),
    reserved_subscriptions integer NOT NULL CHECK (reserved_subscriptions >= 0),
    reserved_cdc_buffer_bytes bigint NOT NULL CHECK (reserved_cdc_buffer_bytes >= 0),
    CHECK (reserved_subscriptions <= max_running_subscriptions),
    CHECK (reserved_cdc_buffer_bytes <= max_total_cdc_buffer_bytes)
);
REVOKE ALL ON lake_replication.native_resource_limits FROM PUBLIC;
INSERT INTO lake_replication.native_resource_limits
    (id,reserved_subscriptions,reserved_cdc_buffer_bytes)
SELECT true,count(*)::integer,coalesce(sum(cdc_buffer_bytes),0)
FROM lake_replication.native_registration WHERE running;

-- A single row update serializes admission with configuration and applies its
-- increment to the latest counters even when the caller's snapshot is older.
CREATE FUNCTION lake_replication.reserve_native_resources()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    subscriptions integer := 0;
    bytes integer := 0;
BEGIN
    IF TG_OP <> 'INSERT' AND OLD.running THEN
        subscriptions := subscriptions - 1;
        bytes := bytes - OLD.cdc_buffer_bytes;
    END IF;
    IF TG_OP <> 'DELETE' AND NEW.running THEN
        subscriptions := subscriptions + 1;
        bytes := bytes + NEW.cdc_buffer_bytes;
    END IF;
    IF subscriptions <> 0 OR bytes <> 0 THEN
        UPDATE lake_replication.native_resource_limits
        SET reserved_subscriptions=reserved_subscriptions+subscriptions,
            reserved_cdc_buffer_bytes=reserved_cdc_buffer_bytes+bytes
        WHERE id
          AND (max_running_subscriptions IS NULL
               OR reserved_subscriptions+subscriptions <= max_running_subscriptions)
          AND (max_total_cdc_buffer_bytes IS NULL
               OR reserved_cdc_buffer_bytes+bytes <= max_total_cdc_buffer_bytes);
        IF NOT FOUND THEN
            RAISE EXCEPTION 'native subscription exceeds configured resource limits' USING ERRCODE='53000';
        END IF;
    END IF;
    RETURN NULL;
END $$;
REVOKE ALL ON FUNCTION lake_replication.reserve_native_resources() FROM PUBLIC;
CREATE TRIGGER reserve_native_resources
AFTER INSERT OR UPDATE OF running,cdc_buffer_bytes OR DELETE ON lake_replication.native_registration
FOR EACH ROW EXECUTE FUNCTION lake_replication.reserve_native_resources();

CREATE FUNCTION lake_replication.set_native_resource_limits(
    p_max_running_subscriptions integer, p_max_total_cdc_buffer_bytes bigint
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_max_running_subscriptions < 0 OR p_max_total_cdc_buffer_bytes < 0 THEN
        RAISE EXCEPTION 'native resource limits must be nonnegative' USING ERRCODE='22023';
    END IF;
    UPDATE lake_replication.native_resource_limits
    SET max_running_subscriptions=p_max_running_subscriptions,
        max_total_cdc_buffer_bytes=p_max_total_cdc_buffer_bytes
    WHERE id
      AND (p_max_running_subscriptions IS NULL OR reserved_subscriptions <= p_max_running_subscriptions)
      AND (p_max_total_cdc_buffer_bytes IS NULL OR reserved_cdc_buffer_bytes <= p_max_total_cdc_buffer_bytes);
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native resource limits are below current reservations' USING ERRCODE='53000';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.set_native_resource_limits(integer,bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.set_native_resource_limits(integer,bigint) TO lake_replication_admin;

CREATE FUNCTION lake_replication.set_native_subscription_budget(
    p_subscription bigint, p_cdc_buffer_bytes integer, p_wal_warning_bytes bigint, p_wal_critical_bytes bigint
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_cdc_buffer_bytes IS NULL OR p_cdc_buffer_bytes NOT BETWEEN 1 AND 8388608
       OR p_wal_warning_bytes <= 0 OR p_wal_critical_bytes <= 0
       OR p_wal_warning_bytes >= p_wal_critical_bytes THEN
        RAISE EXCEPTION 'invalid native subscription resource budget' USING ERRCODE='22023';
    END IF;
    UPDATE lake_replication.native_registration
    SET cdc_buffer_bytes=p_cdc_buffer_bytes, wal_warning_bytes=p_wal_warning_bytes,
        wal_critical_bytes=p_wal_critical_bytes
    WHERE subscription_id=p_subscription AND (NOT running OR cdc_buffer_bytes=p_cdc_buffer_bytes);
    IF NOT FOUND THEN
        RAISE EXCEPTION 'CDC buffer changes require a stopped native subscription' USING ERRCODE='55000';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.set_native_subscription_budget(bigint,integer,bigint,bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.set_native_subscription_budget(bigint,integer,bigint,bigint)
    TO lake_replication_admin;

CREATE FUNCTION lake_replication.set_native_publication_strategy(p_subscription bigint,p_strategy text)
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    UPDATE lake_replication.native_registration SET publication_strategy=p_strategy
    WHERE subscription_id=p_subscription AND NOT running;
    IF NOT FOUND THEN RAISE EXCEPTION 'strategy changes require a stopped native subscription'; END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.set_native_publication_strategy(bigint,text) FROM PUBLIC;

CREATE FUNCTION lake_replication.drop_native_control()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    scope text := 'lake_direct_' || OLD.subscription_id;
BEGIN
    IF EXISTS (SELECT FROM pg_namespace WHERE oid=OLD.control_namespace AND nspname=scope
               AND nspowner=current_user::regrole::oid) THEN
        EXECUTE format('DROP SCHEMA %I CASCADE',scope);
    END IF;
    RETURN OLD;
END $$;
REVOKE ALL ON FUNCTION lake_replication.drop_native_control() FROM PUBLIC;
CREATE TRIGGER drop_native_control AFTER DELETE ON lake_replication.native_registration
FOR EACH ROW EXECUTE FUNCTION lake_replication.drop_native_control();

-- The scoped writer template is installed by the opt-in bundle.
CREATE FUNCTION lake_replication.prepare_native_worker(p_subscription bigint, p_generation bigint)
RETURNS TABLE(control_schema text, activated boolean, cdc_buffer_bytes integer)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    reservation lake_replication.native_registration%ROWTYPE;
    slot record;
    has_stream boolean;
    has_snapshot boolean;
    has_copy_state boolean;
    valid_receipt boolean;
    failure text;
    diagnostic text;
    replay_floor pg_lsn;
    pending_attempt bigint;
    private_attempt bigint;
    private_source oid;
BEGIN
    -- Serialize with stop/drop before taking the launch and registration fences.
    PERFORM FROM lake_replication.service_status WHERE subscription_id=p_subscription
        FOR NO KEY UPDATE;
    PERFORM lake_replication.assert_native_worker(p_subscription, p_generation);
    SELECT * INTO STRICT reservation FROM lake_replication.native_registration
    WHERE subscription_id=p_subscription;
    IF reservation.slot_state <> 'ready' THEN
        RAISE EXCEPTION 'native controller has not confirmed slot provisioning' USING ERRCODE='55000';
    END IF;
    control_schema := 'lake_direct_' || p_subscription;
    -- A keeper owns the attempt until both original backends exit. A pending
    -- row lets the supervisor poll desired state without launching a child.
    -- Even after successful cleanup, commit it before checking the receipt.
    SELECT k.attempt_id INTO pending_attempt FROM lake_replication.native_snapshot_keepers k
    WHERE k.subscription_id=p_subscription AND k.released_at IS NULL;
    IF FOUND THEN
        BEGIN
            PERFORM lake_replication.reconcile_native_snapshot_keeper(p_subscription,pending_attempt);
        EXCEPTION
            WHEN lock_not_available THEN
                -- Retain the charge and poll desired state before retrying.
                NULL;
            WHEN object_not_in_prerequisite_state OR undefined_table OR no_data_found
                 OR too_many_rows OR dependent_objects_still_exist THEN
                failure := 'invalid_control';
                diagnostic := 'native snapshot cleanup requires inspection of the reservation and stage';
        END;
        IF failure IS NULL THEN
            RETURN NEXT;
            RETURN;
        END IF;
    END IF;
    SELECT a.attempt_id,a.source_relation INTO private_attempt,private_source
    FROM lake_replication.native_snapshot_activations a WHERE a.subscription_id=p_subscription
    ORDER BY a.source_relation LIMIT 1;
    SELECT * INTO slot FROM pg_replication_slots WHERE slot_name=reservation.slot_name;
    IF failure IS NOT NULL THEN
        -- Preserve the cleanup diagnostic and skip any bootstrap or capture.
        NULL;
    ELSIF NOT FOUND OR slot.plugin IS DISTINCT FROM 'pgoutput'
       OR slot.database IS DISTINCT FROM current_database() OR slot.temporary
       OR slot.invalidation_reason IS NOT NULL OR slot.restart_lsn IS NULL
       OR slot.confirmed_flush_lsn IS NULL OR slot.restart_lsn > slot.confirmed_flush_lsn THEN
        failure := 'resync_required';
    ELSIF private_attempt IS NOT NULL THEN
        BEGIN
            PERFORM lake_replication.check_native_snapshot_dispatch(
                p_subscription,p_generation,private_attempt,private_source,true);
            UPDATE lake_replication.native_snapshot_keepers SET dispatch_verified_at=clock_timestamp()
            WHERE attempt_id=private_attempt AND dispatch_verified_at IS NULL;
            has_stream := true;
        EXCEPTION WHEN object_not_in_prerequisite_state OR undefined_table OR undefined_column
                       OR invalid_schema_name OR no_data_found OR too_many_rows THEN
            failure := 'invalid_control';
            diagnostic := 'native snapshot handoff does not match the retained slot and durable control state';
        END;
    ELSIF EXISTS (SELECT FROM lake_replication.native_snapshot_keepers k
                  WHERE k.subscription_id=p_subscription AND k.activated) THEN
        failure := 'incomplete_activation';
        diagnostic := 'native snapshot activation receipt is missing';
    ELSIF reservation.control_namespace IS NULL THEN
        PERFORM lake_replication.install_native_control(p_subscription);
        UPDATE lake_replication.native_registration SET control_namespace=to_regnamespace(control_schema)
        WHERE subscription_id=p_subscription;
        has_stream := false;
    ELSIF NOT EXISTS (SELECT FROM pg_namespace WHERE nspname=control_schema
                      AND oid=reservation.control_namespace
                      AND nspowner=current_user::regrole::oid) THEN
        failure := 'invalid_control';
        diagnostic := 'native control schema ownership mismatch';
    ELSE
        EXECUTE format('SELECT EXISTS (SELECT FROM ONLY %1$I.stream),
                               EXISTS (SELECT FROM ONLY %1$I.snapshot_state),
                               EXISTS (SELECT FROM ONLY %1$I.mapping)
                               OR EXISTS (SELECT FROM ONLY %1$I.snapshot_tables)', control_schema)
            INTO has_stream,has_snapshot,has_copy_state;
        IF reservation.snapshot_mode='resumable' AND (has_stream OR NOT EXISTS (
            SELECT FROM pg_proc p WHERE p.pronamespace=reservation.control_namespace
              AND p.proowner=current_user::regrole::oid AND p.proname='keeper_page_size'
              AND p.pronargs=0 AND p.prokind='f' AND NOT p.proretset AND p.prorettype='integer'::regtype
        )) THEN
            failure := 'invalid_control';
            diagnostic := 'resumable snapshot selector or activation receipt is missing';
        ELSIF has_stream IS DISTINCT FROM has_snapshot
           OR (NOT has_stream AND (has_copy_state OR EXISTS (
               SELECT FROM lake_replication.native_target_identity WHERE subscription_id=p_subscription))) THEN
            failure := 'incomplete_activation';
            diagnostic := 'incomplete native activation receipt';
        ELSIF has_stream THEN
            EXECUTE format($receipt$
                SELECT coalesce(s.replay_lsn,s.published_lsn),
                       s.slot_name=$1 AND s.publication=$2 AND s.system_identifier=$3
                       AND s.database_oid=$4 AND s.timeline=$5 AND a.consistent_lsn>'0/0'::pg_lsn
                       AND coalesce(s.replay_lsn,s.published_lsn) BETWEEN a.consistent_lsn AND s.published_lsn
                FROM ONLY %1$I.stream s JOIN ONLY %1$I.snapshot_state a USING (id)
                WHERE s.id=1
            $receipt$,control_schema) INTO replay_floor,valid_receipt
                USING reservation.slot_name,reservation.publication,reservation.system_identifier::text,
                      reservation.database_oid,reservation.timeline;
            IF valid_receipt IS NOT TRUE THEN
                failure := 'invalid_control';
                diagnostic := 'native activation source or replay boundary mismatch';
            ELSIF slot.confirmed_flush_lsn > replay_floor THEN
                failure := 'resync_required';
            END IF;
        END IF;
    END IF;
    IF failure IS NOT NULL THEN
        -- Raising here would roll back both the diagnostic and the launch fence.
        PERFORM lake_replication.report_native_service_failure(p_subscription,p_generation,
            coalesce(diagnostic,'native logical slot requires resynchronization'),NULL);
        UPDATE lake_replication.worker_launch_config SET native_failure=failure
        WHERE subscription_id=p_subscription AND config_generation=p_generation;
        RETURN;
    END IF;
    activated := has_stream;
    cdc_buffer_bytes := reservation.cdc_buffer_bytes;
    RETURN NEXT;
END $$;
REVOKE ALL ON FUNCTION lake_replication.prepare_native_worker(bigint,bigint) FROM PUBLIC;

COMMIT;
