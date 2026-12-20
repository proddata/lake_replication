CREATE TABLE lake_replication.native_snapshot_limits (
    id boolean PRIMARY KEY CHECK (id),
    max_active_copies integer CHECK (max_active_copies >= 0),
    max_copy_bytes bigint CHECK (max_copy_bytes >= 0),
    max_total_copy_bytes bigint CHECK (max_total_copy_bytes >= 0)
);
INSERT INTO lake_replication.native_snapshot_limits (id) VALUES (true);

CREATE TABLE lake_replication.native_snapshot_reservations (
    subscription_id bigint PRIMARY KEY REFERENCES lake_replication.native_registration ON DELETE CASCADE,
    generation bigint NOT NULL,
    backend_pid integer NOT NULL,
    backend_started_at timestamptz NOT NULL,
    source_tables oid[] NOT NULL CHECK (cardinality(source_tables) BETWEEN 1 AND 32),
    estimated_copy_bytes bigint NOT NULL CHECK (estimated_copy_bytes >= 0)
);
REVOKE ALL ON lake_replication.native_snapshot_limits, lake_replication.native_snapshot_reservations FROM PUBLIC;

CREATE FUNCTION lake_replication.active_native_snapshots()
RETURNS SETOF lake_replication.native_snapshot_reservations
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT r.* FROM lake_replication.native_snapshot_reservations r
    JOIN pg_stat_activity a ON (a.pid,a.backend_start)=(r.backend_pid,r.backend_started_at)
$$;
REVOKE ALL ON FUNCTION lake_replication.active_native_snapshots() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.active_native_snapshots() TO lake_replication_admin;
CREATE VIEW lake_replication.native_snapshot_status AS SELECT * FROM lake_replication.active_native_snapshots();
REVOKE ALL ON lake_replication.native_snapshot_status FROM PUBLIC;
GRANT SELECT ON lake_replication.native_snapshot_status TO lake_replication_admin;

CREATE FUNCTION lake_replication.set_native_snapshot_limits(
    p_max_active_copies integer, p_max_copy_bytes bigint, p_max_total_copy_bytes bigint
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    active_copies bigint;
    largest_copy bigint;
    copied_bytes numeric;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'native snapshot configuration requires read committed' USING ERRCODE='25001';
    END IF;
    IF p_max_active_copies < 0 OR p_max_copy_bytes < 0 OR p_max_total_copy_bytes < 0 THEN
        RAISE EXCEPTION 'native snapshot limits must be nonnegative' USING ERRCODE='22023';
    END IF;
    UPDATE lake_replication.native_snapshot_limits SET max_active_copies=p_max_active_copies,
        max_copy_bytes=p_max_copy_bytes,max_total_copy_bytes=p_max_total_copy_bytes WHERE id;
    PERFORM pg_stat_clear_snapshot();
    SELECT count(*),max(estimated_copy_bytes),coalesce(sum(estimated_copy_bytes),0)
    INTO active_copies,largest_copy,copied_bytes FROM lake_replication.native_snapshot_status;
    IF active_copies > p_max_active_copies OR largest_copy > p_max_copy_bytes
       OR copied_bytes > p_max_total_copy_bytes THEN
        RAISE EXCEPTION 'native snapshot limits are below active reservations' USING ERRCODE='53000';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.set_native_snapshot_limits(integer,bigint,bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.set_native_snapshot_limits(integer,bigint,bigint) TO lake_replication_admin;

CREATE FUNCTION lake_replication.reserve_native_snapshot(
    p_subscription bigint, p_generation bigint, p_guard_pid integer, p_guarded_tables oid[]
)
RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    limits lake_replication.native_snapshot_limits%ROWTYPE;
    registration lake_replication.native_registration%ROWTYPE;
    active_copies bigint;
    reserved_bytes numeric;
    estimate bigint;
    source_tables oid[];
    backend_started_at timestamptz;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'native snapshot admission requires read committed' USING ERRCODE='25001';
    END IF;
    PERFORM lake_replication.assert_native_worker(p_subscription,p_generation);
    SELECT * INTO STRICT registration FROM lake_replication.native_registration
    WHERE subscription_id=p_subscription;
    -- A valid registration may have reserved a pre-existing empty schema.
    -- The receipt, rather than the namespace OID, distinguishes activation.
    IF registration.slot_state <> 'ready' OR EXISTS (
        SELECT FROM lake_replication.native_receipt(p_subscription)) THEN
        RAISE EXCEPTION 'native snapshot is not pending' USING ERRCODE='55000';
    END IF;

    -- Serialize configuration and admissions. Admission is committed on the
    -- copy backend before importing the exported repeatable-read snapshot.
    SELECT * INTO STRICT limits FROM lake_replication.native_snapshot_limits WHERE id FOR UPDATE;
    PERFORM pg_stat_clear_snapshot();
    DELETE FROM lake_replication.native_snapshot_reservations r WHERE NOT EXISTS (
        SELECT FROM lake_replication.native_snapshot_status a WHERE a.subscription_id=r.subscription_id);
    IF EXISTS (SELECT FROM lake_replication.native_snapshot_reservations WHERE subscription_id=p_subscription) THEN
        RAISE EXCEPTION 'native snapshot already has an active reservation' USING ERRCODE='53000';
    END IF;
    SELECT count(*),coalesce(sum(estimated_copy_bytes),0) INTO active_copies,reserved_bytes
    FROM lake_replication.native_snapshot_reservations;
    IF active_copies >= limits.max_active_copies THEN
        RAISE EXCEPTION 'native snapshot concurrent copy limit reached' USING ERRCODE='53000';
    END IF;
    SELECT array_agg(c.oid ORDER BY c.oid), coalesce(sum(pg_table_size(c.oid)),0)::bigint INTO source_tables,estimate
    FROM pg_publication p JOIN pg_publication_rel pr ON pr.prpubid=p.oid
    JOIN pg_class c ON c.oid=pr.prrelid
    WHERE p.oid=registration.publication_oid AND p.pubname=registration.publication AND c.relkind='r';
    IF coalesce(cardinality(source_tables),0) NOT BETWEEN 1 AND 32 THEN
        RAISE EXCEPTION 'native snapshot has an invalid source table count' USING ERRCODE='55000';
    END IF;
    IF source_tables IS DISTINCT FROM registration.source_tables
       OR source_tables IS DISTINCT FROM p_guarded_tables OR p_guard_pid=pg_backend_pid()
       OR NOT EXISTS (SELECT FROM pg_stat_activity a WHERE a.pid=p_guard_pid
           AND a.datid=registration.database_oid AND a.usesysid=registration.worker_oid)
       OR EXISTS (SELECT FROM unnest(source_tables) AS t(relation) WHERE NOT EXISTS (
           SELECT FROM pg_locks l WHERE l.pid=p_guard_pid AND l.database=registration.database_oid
             AND l.relation=t.relation AND l.locktype='relation' AND l.mode='AccessShareLock' AND l.granted)) THEN
        RAISE EXCEPTION 'native snapshot source protection does not match its publication' USING ERRCODE='55000';
    END IF;
    IF estimate > limits.max_copy_bytes OR estimate + reserved_bytes > limits.max_total_copy_bytes THEN
        RAISE EXCEPTION 'native snapshot estimated copy work exceeds configured limits' USING ERRCODE='53000';
    END IF;
    SELECT a.backend_start INTO STRICT backend_started_at FROM pg_stat_activity a WHERE a.pid=pg_backend_pid();
    INSERT INTO lake_replication.native_snapshot_reservations
        VALUES (p_subscription,p_generation,pg_backend_pid(),backend_started_at,source_tables,estimate);
    RETURN estimate;
END $$;
REVOKE ALL ON FUNCTION lake_replication.reserve_native_snapshot(bigint,bigint,integer,oid[]) FROM PUBLIC;
