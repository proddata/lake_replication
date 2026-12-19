-- Disposable database-local bootstrap admission. Install as the fixture
-- controller before exporting the snapshot. Hold the admission lock through
-- cutover COMMIT. External leadership and slot provisioning belong to the controller.
BEGIN;
CREATE SCHEMA direct_bootstrap_fixture;
REVOKE ALL ON SCHEMA direct_bootstrap_fixture FROM PUBLIC;

CREATE TABLE direct_bootstrap_fixture.claim (
    subscription_id bigint PRIMARY KEY CHECK (subscription_id > 0),
    target_schema name NOT NULL UNIQUE,
    slot_name name NOT NULL UNIQUE,
    publication name NOT NULL,
    generation bigint NOT NULL CHECK (generation > 0),
    worker_oid oid NOT NULL UNIQUE,
    running boolean NOT NULL DEFAULT false
);
REVOKE ALL ON TABLE direct_bootstrap_fixture.claim FROM PUBLIC;

CREATE FUNCTION direct_bootstrap_fixture.admit(
    requested_subscription bigint, requested_generation bigint,
    requested_target name, requested_slot name, requested_publication name
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF pg_is_in_recovery() THEN
        RAISE EXCEPTION 'bootstrap requires a PostgreSQL primary';
    END IF;
    PERFORM FROM direct_bootstrap_fixture.claim c
    WHERE c.subscription_id = requested_subscription
        AND c.generation = requested_generation
        AND c.target_schema = requested_target
        AND c.slot_name = requested_slot
        AND c.publication = requested_publication
        AND c.worker_oid = session_user::regrole::oid
        AND c.running
    FOR SHARE OF c;
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE = '42501', MESSAGE = 'bootstrap claim is stopped, stale, or unbound';
    END IF;
END $$;
REVOKE ALL ON FUNCTION direct_bootstrap_fixture.admit(bigint,bigint,name,name,name) FROM PUBLIC;
COMMIT;

-- The assertions use fresh roles and roll back all test rows and grants.
BEGIN;
CREATE ROLE direct_bootstrap_fixture_worker LOGIN;
CREATE ROLE direct_bootstrap_fixture_other LOGIN;
INSERT INTO direct_bootstrap_fixture.claim VALUES
    (1, 'mirror_a', 'slot_a', 'pub_a', 1, 'direct_bootstrap_fixture_worker'::regrole::oid, true);
DO $$
BEGIN
    BEGIN
        INSERT INTO direct_bootstrap_fixture.claim VALUES
            (2, 'mirror_a', 'slot_b', 'pub_b', 1, 'direct_bootstrap_fixture_other'::regrole::oid, true);
        RAISE EXCEPTION 'accepted duplicate target claim';
    EXCEPTION WHEN unique_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO direct_bootstrap_fixture.claim VALUES
            (2, 'mirror_b', 'slot_a', 'pub_b', 1, 'direct_bootstrap_fixture_other'::regrole::oid, true);
        RAISE EXCEPTION 'accepted duplicate slot claim';
    EXCEPTION WHEN unique_violation THEN NULL;
    END;
    INSERT INTO direct_bootstrap_fixture.claim VALUES
        (2, 'mirror_b', 'slot_b', 'pub_b', 1, 'direct_bootstrap_fixture_other'::regrole::oid, true);
END $$;
GRANT USAGE ON SCHEMA direct_bootstrap_fixture TO direct_bootstrap_fixture_worker;
GRANT EXECUTE ON FUNCTION direct_bootstrap_fixture.admit(bigint,bigint,name,name,name) TO direct_bootstrap_fixture_worker;
SET SESSION AUTHORIZATION direct_bootstrap_fixture_worker;
SELECT direct_bootstrap_fixture.admit(1, 1, 'mirror_a', 'slot_a', 'pub_a');
DO $$
BEGIN
    BEGIN
        PERFORM direct_bootstrap_fixture.admit(2, 1, 'mirror_b', 'slot_b', 'pub_b');
        RAISE EXCEPTION 'accepted another subscription login';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    BEGIN
        PERFORM direct_bootstrap_fixture.admit(1, 2, 'mirror_a', 'slot_a', 'pub_a');
        RAISE EXCEPTION 'accepted a forged generation';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    BEGIN
        UPDATE direct_bootstrap_fixture.claim SET generation = 2 WHERE subscription_id = 1;
        RAISE EXCEPTION 'worker changed its claim';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
END $$;
RESET SESSION AUTHORIZATION;
UPDATE direct_bootstrap_fixture.claim SET generation = 2, running = false WHERE subscription_id = 1;
SET SESSION AUTHORIZATION direct_bootstrap_fixture_worker;
DO $$
BEGIN
    BEGIN
        PERFORM direct_bootstrap_fixture.admit(1, 1, 'mirror_a', 'slot_a', 'pub_a');
        RAISE EXCEPTION 'accepted a stopped generation';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
END $$;
RESET SESSION AUTHORIZATION;
ROLLBACK;
