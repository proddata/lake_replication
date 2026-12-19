-- Disposable cross-mode preflight. Install after managed_admission.sql.
-- Native bootstrap reserves an entire schema. Journal workers may already
-- have mapped tables there or may create them later from launch configuration.
-- The journal mapping guard participates in the schema fence. The native
-- controller must acquire it before checking and inserting a reservation.
-- Journal launch registration and target DDL still need runtime integration.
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

BEGIN;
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
COMMIT;
