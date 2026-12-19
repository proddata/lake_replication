BEGIN;

ALTER TABLE lake_replication.native_registration ADD COLUMN control_namespace oid;

ALTER TABLE lake_replication.native_registration ADD COLUMN publication_strategy text
    NOT NULL DEFAULT 'ordered' CHECK (publication_strategy IN ('ordered','grouped'));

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
RETURNS TABLE(control_schema text, activated boolean)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    reservation lake_replication.native_registration%ROWTYPE;
    slot record;
    has_stream boolean;
    has_snapshot boolean;
BEGIN
    PERFORM lake_replication.assert_native_worker(p_subscription, p_generation);
    SELECT * INTO STRICT reservation FROM lake_replication.native_registration
    WHERE subscription_id=p_subscription;
    SELECT * INTO slot FROM pg_replication_slots WHERE slot_name=reservation.slot_name;
    IF NOT FOUND OR slot.plugin IS DISTINCT FROM 'pgoutput'
       OR slot.database IS DISTINCT FROM current_database() OR slot.temporary
       OR slot.invalidation_reason IS NOT NULL OR slot.restart_lsn IS NULL
       OR slot.confirmed_flush_lsn IS NULL THEN
        RAISE EXCEPTION 'native logical slot requires resynchronization' USING ERRCODE='55000';
    END IF;
    control_schema := 'lake_direct_' || p_subscription;
    IF reservation.control_namespace IS NULL THEN
        PERFORM lake_replication.install_native_control(p_subscription);
        UPDATE lake_replication.native_registration SET control_namespace=to_regnamespace(control_schema)
        WHERE subscription_id=p_subscription;
    ELSIF NOT EXISTS (SELECT FROM pg_namespace WHERE nspname=control_schema
                      AND oid=reservation.control_namespace
                      AND nspowner=current_user::regrole::oid) THEN
        RAISE EXCEPTION 'native control schema ownership mismatch' USING ERRCODE='55000';
    END IF;
    EXECUTE format('SELECT EXISTS (SELECT FROM %I.stream), EXISTS (SELECT FROM %I.snapshot_state)',
                   control_schema,control_schema) INTO has_stream,has_snapshot;
    IF has_stream IS DISTINCT FROM has_snapshot THEN
        RAISE EXCEPTION 'incomplete native activation receipt' USING ERRCODE='55000';
    END IF;
    activated := has_stream;
    RETURN NEXT;
END $$;
-- Admission verifies the authenticated login and generation before any work.

COMMIT;
