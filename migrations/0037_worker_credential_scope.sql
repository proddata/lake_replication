BEGIN;

ALTER TABLE lake_replication.worker_launch_config ADD COLUMN journal_worker_oid oid;

COMMENT ON COLUMN lake_replication.worker_launch_config.journal_worker_oid IS
    'Destination login authorized to retrieve this journaled subscription''s source credentials.';

CREATE FUNCTION lake_replication.journal_worker_login_oid(p_login text)
RETURNS oid LANGUAGE plpgsql STABLE STRICT SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    login_oid oid;
BEGIN
    IF p_login = '' THEN
        RETURN NULL;
    END IF;
    SELECT oid INTO login_oid FROM pg_roles
    WHERE rolname::text = p_login AND rolcanlogin
      AND pg_has_role(oid, 'lake_replication_worker', 'USAGE');
    IF NOT FOUND THEN
        RAISE EXCEPTION 'lake_journal_worker must be an existing login with lake_replication_worker privileges'
            USING ERRCODE='22023';
    END IF;
    RETURN login_oid;
END $$;
REVOKE ALL ON FUNCTION lake_replication.journal_worker_login_oid(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.journal_worker_login_oid(text) TO lake_replication_admin;

-- The launch row lock serializes successful reads with reassignment, removal,
-- and stale repeatable-read transactions. The authenticated login is invariant
-- under SET ROLE. Membership grants execution, while the row grants scope.
CREATE FUNCTION lake_replication.assert_journal_credential_access(p_subscription_id bigint)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM FROM lake_replication.worker_launch_config AS launch
    JOIN pg_roles AS login ON login.rolname = session_user
    WHERE launch.subscription_id = p_subscription_id AND launch.publication_mode = 'journaled'
      AND ((login.rolsuper AND launch.journal_worker_oid IS NULL)
        OR (login.rolcanlogin AND login.oid = launch.journal_worker_oid
          AND pg_has_role(login.oid, 'lake_replication_worker', 'USAGE')
          AND lake_replication.worker_binding_matches(p_subscription_id)))
    FOR SHARE OF launch NOWAIT;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'journaled worker credential access denied' USING ERRCODE='42501';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.assert_journal_credential_access(bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION lake_replication.source_credentials(p_subscription_id bigint)
RETURNS TABLE(source_user text, source_password text)
LANGUAGE plpgsql STRICT SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM lake_replication.assert_journal_credential_access(p_subscription_id);
    RETURN QUERY SELECT connection.source_user, connection.source_password
    FROM lake_replication.source_connections AS connection
    WHERE connection.subscription_id = p_subscription_id;
END $$;

-- The TLS parser has access only through one of the scoped entry points.
CREATE FUNCTION lake_replication.read_source_tls_policy(bigint)
RETURNS text[] LANGUAGE C STABLE STRICT SET search_path=pg_catalog,pg_temp
AS 'MODULE_PATHNAME', 'lake_replication_source_tls_settings';
REVOKE ALL ON FUNCTION lake_replication.read_source_tls_policy(bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION lake_replication.source_tls_settings(bigint)
RETURNS text[] LANGUAGE plpgsql STRICT SECURITY DEFINER SET search_path=pg_catalog,lake_replication,pg_temp AS $$
BEGIN
    PERFORM lake_replication.assert_journal_credential_access($1);
    RETURN lake_replication.read_source_tls_policy($1);
END $$;

CREATE OR REPLACE FUNCTION lake_replication.native_source_credentials(p_subscription_id bigint,p_generation bigint)
RETURNS TABLE(source_user text, source_password text, tls_mode text, tls_rootcert text, tls_hostname text)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE tls text[];
BEGIN
    IF NOT lake_replication.native_control_admitted(p_subscription_id,p_generation) THEN
        RAISE EXCEPTION 'native worker credential admission failed' USING ERRCODE='42501';
    END IF;
    tls := lake_replication.read_source_tls_policy(p_subscription_id);
    RETURN QUERY SELECT connection.source_user,connection.source_password,tls[1],tls[2],tls[3]
    FROM lake_replication.source_connections AS connection
    WHERE connection.subscription_id = p_subscription_id;
END $$;

COMMIT;
