ALTER TABLE lake_replication.native_snapshot_limits
    ADD COLUMN min_data_free_bytes bigint CHECK (min_data_free_bytes >= 0),
    ADD COLUMN min_wal_free_bytes bigint CHECK (min_wal_free_bytes >= 0);

CREATE FUNCTION lake_replication.sample_native_filesystems(
    OUT data_free_bytes bigint, OUT wal_free_bytes bigint, OUT shared_filesystem boolean
) RETURNS record AS 'MODULE_PATHNAME', 'lake_replication_sample_native_filesystems'
LANGUAGE C VOLATILE;
REVOKE ALL ON FUNCTION lake_replication.sample_native_filesystems() FROM PUBLIC;

CREATE FUNCTION lake_replication.set_native_filesystem_limits(
    p_min_data_free_bytes bigint, p_min_wal_free_bytes bigint
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'native filesystem configuration requires read committed' USING ERRCODE='25001';
    END IF;
    IF p_min_data_free_bytes < 0 OR p_min_wal_free_bytes < 0 THEN
        RAISE EXCEPTION 'native filesystem floors must be nonnegative' USING ERRCODE='22023';
    END IF;
    -- Update the same row locked by snapshot admission to serialize policy changes.
    UPDATE lake_replication.native_snapshot_limits
    SET min_data_free_bytes=p_min_data_free_bytes,min_wal_free_bytes=p_min_wal_free_bytes WHERE id;
END $$;
REVOKE ALL ON FUNCTION lake_replication.set_native_filesystem_limits(bigint,bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.set_native_filesystem_limits(bigint,bigint) TO lake_replication_admin;

-- Charge each estimate against the data filesystem. The same estimate applies
-- to the WAL floor when WAL shares that filesystem. Count the estimate once
-- for each floor comparison, even if both floors apply on the same mount.
CREATE FUNCTION lake_replication.native_filesystem_headroom(p_snapshot_bytes numeric)
RETURNS TABLE (filesystem text, sampled_at timestamptz, shared_filesystem boolean,
               available_bytes bigint, min_free_bytes bigint, estimated_snapshot_bytes numeric,
               pressure_state text)
LANGUAGE sql VOLATILE SET search_path=pg_catalog,pg_temp AS $$
    SELECT f.filesystem,clock_timestamp(),s.shared_filesystem,f.available_bytes,f.min_free_bytes,f.estimate,
           CASE WHEN f.available_bytes IS NULL THEN 'unknown'
                WHEN f.min_free_bytes IS NULL THEN 'unconfigured'
                WHEN f.estimate IS NULL THEN 'unknown'
                WHEN f.available_bytes-f.estimate < f.min_free_bytes THEN 'critical'
                ELSE 'normal' END
    FROM lake_replication.native_snapshot_limits l
    CROSS JOIN lake_replication.sample_native_filesystems() s
    CROSS JOIN LATERAL (VALUES
        ('data',s.data_free_bytes,l.min_data_free_bytes,p_snapshot_bytes),
        ('wal',s.wal_free_bytes,l.min_wal_free_bytes,
            CASE WHEN NOT s.shared_filesystem OR p_snapshot_bytes=0 THEN 0
                 WHEN s.shared_filesystem THEN p_snapshot_bytes END)
    ) f(filesystem,available_bytes,min_free_bytes,estimate)
    WHERE l.id
$$;
REVOKE ALL ON FUNCTION lake_replication.native_filesystem_headroom(numeric) FROM PUBLIC;

CREATE FUNCTION lake_replication.inspect_native_filesystem_pressure()
RETURNS TABLE (filesystem text, sampled_at timestamptz, shared_filesystem boolean,
               available_bytes bigint, min_free_bytes bigint, estimated_snapshot_bytes numeric,
               pressure_state text)
LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT f.* FROM lake_replication.native_filesystem_headroom(
        (SELECT coalesce(sum(estimated_copy_bytes),0) FROM lake_replication.active_native_snapshots())) f
$$;
REVOKE ALL ON FUNCTION lake_replication.inspect_native_filesystem_pressure() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.inspect_native_filesystem_pressure() TO lake_replication_admin;

CREATE VIEW lake_replication.native_filesystem_pressure AS
SELECT * FROM lake_replication.inspect_native_filesystem_pressure();
REVOKE ALL ON lake_replication.native_filesystem_pressure FROM PUBLIC;
GRANT SELECT ON lake_replication.native_filesystem_pressure TO lake_replication_admin;

-- reserve_native_snapshot holds the limits row lock and has already removed
-- abandoned reservations before it inserts. Read and charge active estimates
-- inside that same transaction so concurrent reservations cannot both spend
-- the same headroom.
CREATE FUNCTION lake_replication.enforce_native_snapshot_headroom()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    failure record;
BEGIN
    IF NOT EXISTS (SELECT FROM lake_replication.native_snapshot_limits
                   WHERE id AND (min_data_free_bytes IS NOT NULL OR min_wal_free_bytes IS NOT NULL)) THEN
        RETURN NEW;
    END IF;
    SELECT f.* INTO failure FROM lake_replication.native_filesystem_headroom(
        NEW.estimated_copy_bytes + (SELECT coalesce(sum(estimated_copy_bytes),0)
                                   FROM lake_replication.native_snapshot_reservations)) f
    WHERE f.min_free_bytes IS NOT NULL AND f.pressure_state IN ('critical','unknown')
    ORDER BY f.filesystem LIMIT 1;
    IF FOUND THEN
        RAISE EXCEPTION 'native snapshot admission refused by % filesystem headroom (%)',
            failure.filesystem,failure.pressure_state USING ERRCODE='53000';
    END IF;
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION lake_replication.enforce_native_snapshot_headroom() FROM PUBLIC;
CREATE TRIGGER enforce_native_snapshot_headroom BEFORE INSERT ON lake_replication.native_snapshot_reservations
FOR EACH ROW EXECUTE FUNCTION lake_replication.enforce_native_snapshot_headroom();

-- Private keeper policy is independent of the observational cluster alerts.
ALTER TABLE lake_replication.native_snapshot_limits
    ADD COLUMN max_keeper_retained_wal_bytes bigint CHECK (max_keeper_retained_wal_bytes >= 0);

CREATE FUNCTION lake_replication.set_native_keeper_wal_limit(p_max_bytes bigint)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'keeper WAL configuration requires read committed' USING ERRCODE='25001';
    END IF;
    IF p_max_bytes < 0 THEN
        RAISE EXCEPTION 'keeper WAL limit must be nonnegative' USING ERRCODE='22023';
    END IF;
    UPDATE lake_replication.native_snapshot_limits SET max_keeper_retained_wal_bytes=p_max_bytes WHERE id;
END $$;
REVOKE ALL ON FUNCTION lake_replication.set_native_keeper_wal_limit(bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.set_native_keeper_wal_limit(bigint) TO lake_replication_admin;

-- Called after slot identity checks, with the current reservation already
-- included in active work. Never gate cleanup on available disk or WAL.
CREATE FUNCTION lake_replication.assert_native_keeper_headroom(p_slot name)
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    limits lake_replication.native_snapshot_limits%ROWTYPE;
    retained numeric;
    failure record;
BEGIN
    SELECT * INTO STRICT limits FROM lake_replication.native_snapshot_limits WHERE id;
    IF limits.max_keeper_retained_wal_bytes IS NOT NULL THEN
        SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),restart_lsn) INTO retained
        FROM pg_replication_slots WHERE slot_name=p_slot;
        IF retained IS NULL OR retained < 0 OR retained > limits.max_keeper_retained_wal_bytes THEN
            RAISE EXCEPTION 'native snapshot keeper retained WAL exceeds its limit or is unknown'
                USING ERRCODE='53000';
        END IF;
    END IF;
    IF limits.min_data_free_bytes IS NULL AND limits.min_wal_free_bytes IS NULL THEN
        RETURN;
    END IF;
    SELECT * INTO failure FROM lake_replication.inspect_native_filesystem_pressure()
    WHERE min_free_bytes IS NOT NULL AND pressure_state IN ('critical','unknown')
    ORDER BY filesystem LIMIT 1;
    IF FOUND THEN
        RAISE EXCEPTION 'native snapshot keeper refused by % filesystem headroom (%)',
            failure.filesystem,failure.pressure_state USING ERRCODE='53000';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.assert_native_keeper_headroom(name) FROM PUBLIC;
