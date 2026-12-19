-- Disposable cross-mode preflight. Install after managed_admission.sql.
-- Native bootstrap reserves an entire schema. Journal workers may already
-- have mapped tables there or may create them later from launch configuration.
-- All writers must acquire the schema fence before checking or changing claims.
BEGIN;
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
COMMIT;
