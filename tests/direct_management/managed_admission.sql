BEGIN;

-- A private reservation for an experimental native subscription. Existing
-- subscriptions have no reservation and continue through the journal launcher.
-- No launcher consumes this table until managed cutover is implemented.
CREATE TABLE lake_replication.native_registration (
    subscription_id bigint PRIMARY KEY REFERENCES lake_replication.subscriptions,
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

COMMIT;
