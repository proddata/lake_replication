CREATE TABLE lake_replication.native_snapshot_limits (
    id boolean PRIMARY KEY CHECK (id),
    max_active_copies integer CHECK (max_active_copies >= 0),
    max_copy_bytes bigint CHECK (max_copy_bytes >= 0),
    max_total_copy_bytes bigint CHECK (max_total_copy_bytes >= 0)
);
INSERT INTO lake_replication.native_snapshot_limits (id) VALUES (true);

CREATE TABLE lake_replication.native_snapshot_reservations (
    subscription_id bigint PRIMARY KEY REFERENCES lake_replication.native_registration ON DELETE CASCADE,
    attempt_id bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    generation bigint NOT NULL,
    keeper_owned boolean NOT NULL DEFAULT false,
    database_oid oid NOT NULL,
    backend_pid integer NOT NULL,
    backend_started_at timestamptz NOT NULL,
    guard_pid integer NOT NULL CHECK (guard_pid <> backend_pid),
    guard_started_at timestamptz NOT NULL,
    guard_virtual_transaction text NOT NULL,
    exporter_pid integer NOT NULL CHECK (exporter_pid <> backend_pid AND exporter_pid <> guard_pid),
    exporter_started_at timestamptz NOT NULL,
    exporter_slot name GENERATED ALWAYS AS
        (('lake_direct_copy_' || database_oid::text || '_' || attempt_id::text)::name) STORED,
    source_tables oid[] NOT NULL CHECK (cardinality(source_tables) BETWEEN 1 AND 32),
    estimated_copy_bytes bigint NOT NULL CHECK (estimated_copy_bytes >= 0)
);
REVOKE ALL ON lake_replication.native_snapshot_limits, lake_replication.native_snapshot_reservations FROM PUBLIC;

CREATE FUNCTION lake_replication.active_native_snapshots()
RETURNS SETOF lake_replication.native_snapshot_reservations
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT r.* FROM lake_replication.native_snapshot_reservations r
    WHERE r.keeper_owned OR EXISTS (
        SELECT FROM pg_stat_activity a WHERE (a.pid,a.backend_start)=(r.backend_pid,r.backend_started_at))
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

-- All source relation locks must belong to one transaction of the bound
-- worker's independent guard backend. A reconnected or re-used guard cannot
-- establish that the locks were held continuously from before snapshot export.
CREATE FUNCTION lake_replication.native_snapshot_source_guard(
    p_pid integer, p_database oid, p_worker oid, p_source_tables oid[]
) RETURNS TABLE (backend_started_at timestamptz, virtual_transaction text)
LANGUAGE sql VOLATILE SET search_path=pg_catalog,pg_temp AS $$
    SELECT a.backend_start,l.virtualtransaction
    FROM pg_stat_activity a JOIN pg_locks l ON l.pid=a.pid AND l.database=a.datid
    WHERE a.pid=p_pid AND a.datid=p_database AND a.usesysid=p_worker
      AND l.locktype='relation' AND l.mode='AccessShareLock' AND l.granted
      AND l.relation=ANY(p_source_tables)
    GROUP BY a.backend_start,l.virtualtransaction
    HAVING p_source_tables <@ array_agg(l.relation)
$$;
REVOKE ALL ON FUNCTION lake_replication.native_snapshot_source_guard(integer,oid,oid,oid[]) FROM PUBLIC;

CREATE FUNCTION lake_replication.reserve_native_snapshot_internal(
    p_subscription bigint, p_generation bigint, p_guard_pid integer, p_guarded_tables oid[],
    p_exporter_pid integer, p_keeper_owned boolean, p_minimum_bytes bigint
)
RETURNS TABLE (attempt_id bigint, estimated_copy_bytes bigint, exporter_slot name)
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    limits lake_replication.native_snapshot_limits%ROWTYPE;
    registration lake_replication.native_registration%ROWTYPE;
    active_copies bigint;
    reserved_bytes numeric;
    estimate bigint;
    source_tables oid[];
    backend_started_at timestamptz;
    exporter_started_at timestamptz;
    source_guard record;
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
    DELETE FROM lake_replication.native_snapshot_reservations r WHERE NOT r.keeper_owned AND NOT EXISTS (
        SELECT FROM lake_replication.native_snapshot_status a WHERE a.subscription_id=r.subscription_id);
    IF EXISTS (SELECT FROM lake_replication.native_snapshot_reservations WHERE subscription_id=p_subscription) THEN
        RAISE EXCEPTION 'native snapshot already has an active reservation' USING ERRCODE='53000';
    END IF;
    SELECT count(*),coalesce(sum(r.estimated_copy_bytes),0) INTO active_copies,reserved_bytes
    FROM lake_replication.native_snapshot_reservations r;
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
       OR source_tables IS DISTINCT FROM p_guarded_tables OR p_guard_pid=pg_backend_pid() THEN
        RAISE EXCEPTION 'native snapshot source protection does not match its publication' USING ERRCODE='55000';
    END IF;
    SELECT * INTO source_guard FROM lake_replication.native_snapshot_source_guard(
        p_guard_pid,registration.database_oid,registration.worker_oid,source_tables);
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native snapshot source protection does not match its publication' USING ERRCODE='55000';
    END IF;
    SELECT a.backend_start INTO exporter_started_at FROM pg_stat_activity a
    JOIN lake_replication.source_connections c ON c.subscription_id=p_subscription
    WHERE a.pid=p_exporter_pid AND a.datid=registration.database_oid AND a.usename=c.source_user
      AND a.backend_type='walsender' AND a.application_name='lake_direct_snapshot_owner'
      AND NOT EXISTS (SELECT FROM pg_replication_slots s WHERE s.active_pid=a.pid);
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native snapshot exporter does not match its source connection' USING ERRCODE='55000';
    END IF;
    estimate := greatest(estimate,p_minimum_bytes);
    IF estimate > limits.max_copy_bytes OR estimate + reserved_bytes > limits.max_total_copy_bytes THEN
        RAISE EXCEPTION 'native snapshot estimated copy work exceeds configured limits' USING ERRCODE='53000';
    END IF;
    SELECT a.backend_start INTO STRICT backend_started_at FROM pg_stat_activity a WHERE a.pid=pg_backend_pid();
    RETURN QUERY INSERT INTO lake_replication.native_snapshot_reservations AS r (subscription_id,generation,keeper_owned,database_oid,
        backend_pid,backend_started_at,guard_pid,guard_started_at,guard_virtual_transaction,
        exporter_pid,exporter_started_at,source_tables,estimated_copy_bytes)
        VALUES (p_subscription,p_generation,p_keeper_owned,registration.database_oid,pg_backend_pid(),backend_started_at,p_guard_pid,
            source_guard.backend_started_at,source_guard.virtual_transaction,p_exporter_pid,
            exporter_started_at,source_tables,estimate)
        RETURNING r.attempt_id,r.estimated_copy_bytes,r.exporter_slot;
END $$;
REVOKE ALL ON FUNCTION lake_replication.reserve_native_snapshot_internal(bigint,bigint,integer,oid[],integer,boolean,bigint) FROM PUBLIC;

CREATE FUNCTION lake_replication.reserve_native_snapshot(
    p_subscription bigint,p_generation bigint,p_guard_pid integer,p_guarded_tables oid[],p_exporter_pid integer
) RETURNS TABLE (estimated_copy_bytes bigint,exporter_slot name)
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT r.estimated_copy_bytes,r.exporter_slot
    FROM lake_replication.reserve_native_snapshot_internal(
        p_subscription,p_generation,p_guard_pid,p_guarded_tables,p_exporter_pid,false,0) r
$$;
REVOKE ALL ON FUNCTION lake_replication.reserve_native_snapshot(bigint,bigint,integer,oid[],integer) FROM PUBLIC;

-- The trusted bootstrap wrapper checks the authenticated worker first. Keep
-- this private so no caller can use the guard as a substitute for that fence.
CREATE FUNCTION lake_replication.assert_native_snapshot_keeper(
    reservation lake_replication.native_snapshot_reservations,p_lsn pg_lsn
) RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    registration lake_replication.native_registration%ROWTYPE;
BEGIN
    PERFORM pg_stat_clear_snapshot();
    SELECT * INTO STRICT registration FROM lake_replication.native_registration
    WHERE subscription_id=reservation.subscription_id;
    IF reservation.database_oid IS DISTINCT FROM registration.database_oid
       OR reservation.source_tables IS DISTINCT FROM registration.source_tables
       OR reservation.source_tables IS DISTINCT FROM ARRAY(
           SELECT pr.prrelid FROM pg_publication_rel pr JOIN pg_publication p ON p.oid=pr.prpubid
           WHERE p.oid=registration.publication_oid AND p.pubname=registration.publication ORDER BY pr.prrelid) THEN
        RAISE EXCEPTION 'native snapshot source protection does not match its publication' USING ERRCODE='55000';
    END IF;
    PERFORM FROM lake_replication.native_snapshot_source_guard(reservation.guard_pid,
        registration.database_oid,registration.worker_oid,reservation.source_tables) g
    WHERE g.backend_started_at=reservation.guard_started_at
      AND g.virtual_transaction=reservation.guard_virtual_transaction;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native snapshot source guard transaction was lost' USING ERRCODE='55000';
    END IF;
    PERFORM FROM pg_stat_activity a JOIN lake_replication.source_connections c ON c.subscription_id=reservation.subscription_id
    JOIN pg_replication_slots s ON s.datoid=a.datid AND s.slot_name=reservation.exporter_slot
    WHERE a.pid=reservation.exporter_pid AND a.backend_start=reservation.exporter_started_at
      AND a.datid=registration.database_oid AND a.usename=c.source_user AND a.backend_type='walsender'
      AND a.application_name='lake_direct_snapshot_owner' AND s.active_pid=a.pid
      AND s.temporary AND s.plugin='pgoutput' AND s.invalidation_reason IS NULL AND s.confirmed_flush_lsn=p_lsn
      AND s.restart_lsn<=p_lsn;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native snapshot exporter or export boundary was lost' USING ERRCODE='55000';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.assert_native_snapshot_keeper(lake_replication.native_snapshot_reservations,pg_lsn) FROM PUBLIC;

CREATE FUNCTION lake_replication.assert_native_snapshot_reservation(
    p_subscription bigint,p_generation bigint,p_lsn pg_lsn
) RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    reservation lake_replication.native_snapshot_reservations%ROWTYPE;
BEGIN
    PERFORM pg_stat_clear_snapshot();
    SELECT r.* INTO reservation FROM lake_replication.native_snapshot_reservations r
    JOIN pg_stat_activity a ON (a.pid,a.backend_start)=(r.backend_pid,r.backend_started_at)
    WHERE r.subscription_id=p_subscription AND r.generation=p_generation AND NOT r.keeper_owned
      AND r.backend_pid=pg_backend_pid();
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native bootstrap requires its own snapshot reservation' USING ERRCODE='42501';
    END IF;
    PERFORM lake_replication.assert_native_snapshot_keeper(reservation,p_lsn);
    RETURN reservation.attempt_id;
END $$;
REVOKE ALL ON FUNCTION lake_replication.assert_native_snapshot_reservation(bigint,bigint,pg_lsn) FROM PUBLIC;
