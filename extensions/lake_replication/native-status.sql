-- Publication holds a shared registration lock. Sample the service row instead.
ALTER TABLE lake_replication.service_status
    ADD COLUMN native_sample_generation bigint,
    ADD COLUMN native_sample_pid bigint,
    ADD COLUMN native_sample_rss_bytes bigint,
    ADD COLUMN native_sample_at timestamptz;

CREATE FUNCTION lake_replication.sample_native_worker(
    p_subscription bigint, p_generation bigint, p_supervisor bigint, p_child bigint, p_rss bigint
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM FROM lake_replication.service_status
    WHERE subscription_id=p_subscription AND desired_state='running' AND supervisor_pid=p_supervisor
    FOR NO KEY UPDATE SKIP LOCKED;
    IF FOUND AND lake_replication.native_control_admitted(p_subscription,p_generation) THEN
        UPDATE lake_replication.service_status
        SET native_sample_generation=p_generation, native_sample_pid=p_child,
            native_sample_rss_bytes=p_rss, native_sample_at=clock_timestamp(), heartbeat_at=clock_timestamp()
        WHERE subscription_id=p_subscription;
    END IF;
EXCEPTION WHEN lock_not_available THEN
    RETURN;
END $$;
REVOKE ALL ON FUNCTION lake_replication.sample_native_worker(bigint,bigint,bigint,bigint,bigint) FROM PUBLIC;

-- Installed only in the opt-in bundle. The caller is the supervisor's scoped
-- login. A concurrent stop or generation change wins over a stale report.
CREATE FUNCTION lake_replication.report_native_buffer_limit(p_subscription bigint, p_generation bigint)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM FROM lake_replication.service_status
    WHERE subscription_id=p_subscription AND desired_state='running' FOR NO KEY UPDATE;
    IF FOUND AND lake_replication.native_control_admitted(p_subscription,p_generation) THEN
        PERFORM lake_replication.report_native_service_failure(p_subscription,p_generation,
            'native transaction exceeds CDC buffer or row limit',NULL);
        UPDATE lake_replication.worker_launch_config SET native_failure='buffer_limit'
        WHERE subscription_id=p_subscription AND config_generation=p_generation;
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.report_native_buffer_limit(bigint,bigint) FROM PUBLIC;

CREATE FUNCTION lake_replication.report_native_retry_exhausted(p_subscription bigint, p_generation bigint)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM FROM lake_replication.service_status
    WHERE subscription_id=p_subscription AND desired_state='running' FOR NO KEY UPDATE;
    IF FOUND AND lake_replication.native_control_admitted(p_subscription,p_generation) THEN
        PERFORM lake_replication.report_native_service_failure(p_subscription,p_generation,
            'managed native worker retry limit reached',NULL);
        UPDATE lake_replication.worker_launch_config SET native_failure='retry_exhausted'
        WHERE subscription_id=p_subscription AND config_generation=p_generation;
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.report_native_retry_exhausted(bigint,bigint) FROM PUBLIC;

-- Unauthenticated startup can fail before Rust can report through the scoped
-- worker functions. Only the launcher controller can park this generation.
CREATE FUNCTION lake_replication.park_native_startup_failure(p_subscription bigint, p_generation bigint)
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM FROM lake_replication.service_status
    WHERE subscription_id=p_subscription AND desired_state='running' FOR NO KEY UPDATE;
    IF NOT FOUND THEN RETURN; END IF;
    UPDATE lake_replication.worker_launch_config SET native_failure='startup_failed'
    WHERE subscription_id=p_subscription AND config_generation=p_generation AND desired_state='running'
      AND publication_mode='native' AND native_failure IS NULL;
    IF FOUND THEN
        PERFORM lake_replication.report_service_failure(p_subscription,
            'managed native supervisor could not start or exited before reporting recovery',NULL);
        UPDATE lake_replication.service_status SET state='error', supervisor_pid=NULL
        WHERE subscription_id=p_subscription;
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.park_native_startup_failure(bigint,bigint) FROM PUBLIC;

-- Read only the singleton receipt belonging to a registered, extension-owned
-- schema. Missing receipts are legitimate before bootstrap and during DROP.
CREATE FUNCTION lake_replication.native_receipt(p_subscription bigint)
RETURNS TABLE(published_lsn pg_lsn, replay_floor pg_lsn, commits bigint, publications bigint)
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    scope name;
BEGIN
    SELECT ns.nspname INTO scope FROM lake_replication.native_registration n
    JOIN pg_namespace ns ON ns.oid=n.control_namespace
    JOIN pg_class c ON c.relnamespace=ns.oid AND c.relname='stream'
    WHERE n.subscription_id=p_subscription AND ns.nspname='lake_direct_' || p_subscription
      AND ns.nspowner=current_user::regrole::oid AND c.relowner=ns.nspowner AND c.relkind='r';
    IF FOUND THEN
        RETURN QUERY EXECUTE format('SELECT published_lsn, coalesce(replay_lsn,published_lsn),
            commits, publications FROM ONLY %I.stream WHERE id=1',scope);
    END IF;
EXCEPTION WHEN undefined_table OR invalid_schema_name THEN
    RETURN;
END $$;
REVOKE ALL ON FUNCTION lake_replication.native_receipt(bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.native_receipt(bigint) TO lake_replication_admin;

-- WAL distances include all activity on this primary. Do not add per-slot
-- retained byte distances together, since slots can pin the same segments.
CREATE VIEW lake_replication.native_subscription_status AS
WITH observation AS (
    SELECT n.subscription_id, s.subscription_name, n.publication_strategy, n.generation,
           n.running, l.native_failure, ss.state AS service_state, ss.supervisor_pid,
           ss.total_failures, ss.consecutive_failures, ss.last_error, ss.next_retry_at,
           ss.native_sample_generation, ss.native_sample_pid, ss.native_sample_rss_bytes, ss.native_sample_at,
           false AS streaming_enabled,
           n.cdc_buffer_bytes, n.wal_warning_bytes, n.wal_critical_bytes,
           b.reserved_subscriptions, b.max_running_subscriptions,
           b.reserved_cdc_buffer_bytes, b.max_total_cdc_buffer_bytes,
           n.slot_name, r.active AS slot_active, r.invalidation_reason, r.wal_status,
           r.restart_lsn, r.confirmed_flush_lsn, r.safe_wal_size,
           p.published_lsn, p.replay_floor, p.commits, p.publications,
           round(p.commits::numeric / nullif(p.publications,0),2) AS mean_commits_per_publication,
           pg_wal_lsn_diff(w.lsn,r.restart_lsn)::bigint AS retained_wal_bytes,
           pg_wal_lsn_diff(w.lsn,p.published_lsn)::bigint AS publication_distance_bytes,
           CASE WHEN pg_is_in_recovery() THEN 'standby'
                WHEN n.slot_state <> 'ready' THEN n.slot_state
                WHEN r.slot_name IS NULL THEN 'missing'
                WHEN r.invalidation_reason IS NOT NULL OR r.wal_status='lost' THEN 'invalidated'
                WHEN r.plugin IS DISTINCT FROM 'pgoutput' OR r.datoid IS DISTINCT FROM n.database_oid
                  OR r.temporary OR r.restart_lsn IS NULL OR r.confirmed_flush_lsn IS NULL THEN 'invalid'
                WHEN r.wal_status='unreserved' THEN 'unreserved'
                ELSE 'ready' END AS slot_health
    FROM lake_replication.native_registration n
    JOIN lake_replication.subscriptions s USING(subscription_id)
    JOIN lake_replication.worker_launch_config l USING(subscription_id)
    JOIN lake_replication.service_status ss USING(subscription_id)
    CROSS JOIN lake_replication.native_resource_limits b
    CROSS JOIN (SELECT CASE WHEN NOT pg_is_in_recovery() THEN pg_current_wal_insert_lsn() END AS lsn) w
    LEFT JOIN pg_catalog.pg_replication_slots r ON r.slot_name=n.slot_name
    LEFT JOIN LATERAL lake_replication.native_receipt(n.subscription_id) p ON true
), pressure AS (
    SELECT observation.*,
           CASE WHEN native_failure IS NOT NULL OR service_state='error'
                  OR slot_health IN ('missing','invalidated','invalid','unreserved')
                  OR retained_wal_bytes >= wal_critical_bytes THEN 'critical'
                WHEN retained_wal_bytes >= wal_warning_bytes OR service_state='backoff' THEN 'warning'
                WHEN slot_health <> 'ready' THEN 'unknown'
                ELSE 'normal' END AS pressure_state
    FROM observation
)
SELECT pressure.*,
       CASE WHEN slot_health IN ('missing','invalidated','invalid') OR native_failure='resync_required'
                THEN 'verify slot history and rebuild explicitly'
            WHEN native_failure='buffer_limit' THEN 'disable, review CDC bounds, then resume or rebuild'
            WHEN native_failure='retry_exhausted' THEN 'restore the failed dependency, verify slot health, then disable and enable'
            WHEN native_failure='startup_failed' THEN 'inspect the supervisor log and slot provisioning, correct configuration, then disable and enable'
            WHEN native_failure IS NOT NULL THEN 'inspect native control state before rebuild'
            WHEN slot_health='unreserved' OR retained_wal_bytes >= wal_critical_bytes
                THEN 'restore publication and check WAL disk headroom immediately'
            WHEN pressure_state='warning' THEN 'check publication throughput and retained WAL'
            WHEN pressure_state='critical' THEN 'inspect service failure'
            WHEN pressure_state='unknown' THEN 'check primary and slot provisioning'
            ELSE NULL END AS recovery_action
FROM pressure;
REVOKE ALL ON lake_replication.native_subscription_status FROM PUBLIC;
GRANT SELECT ON lake_replication.native_subscription_status TO lake_replication_admin;

CREATE TABLE lake_replication.native_wal_pressure_limits (
    id boolean PRIMARY KEY CHECK (id),
    warning_bytes bigint CHECK (warning_bytes > 0),
    critical_bytes bigint CHECK (critical_bytes > 0),
    CHECK (warning_bytes < critical_bytes)
);
INSERT INTO lake_replication.native_wal_pressure_limits (id) VALUES (true);
REVOKE ALL ON lake_replication.native_wal_pressure_limits FROM PUBLIC;

CREATE FUNCTION lake_replication.set_native_wal_pressure_limits(p_warning_bytes bigint, p_critical_bytes bigint)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_warning_bytes <= 0 OR p_critical_bytes <= 0 OR p_warning_bytes >= p_critical_bytes THEN
        RAISE EXCEPTION 'invalid aggregate WAL pressure limits' USING ERRCODE='22023';
    END IF;
    UPDATE lake_replication.native_wal_pressure_limits
    SET warning_bytes=p_warning_bytes, critical_bytes=p_critical_bytes WHERE id;
END $$;
REVOKE ALL ON FUNCTION lake_replication.set_native_wal_pressure_limits(bigint,bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.set_native_wal_pressure_limits(bigint,bigint) TO lake_replication_admin;

-- Each scope has one oldest restart position. Cluster scope also accounts for
-- physical slots, unrelated logical slots and slots awaiting drop cleanup.
CREATE VIEW lake_replication.native_wal_pressure AS
WITH slots AS MATERIALIZED (
    SELECT slot_name, slot_type, datoid, plugin, temporary, restart_lsn, wal_status,
           invalidation_reason, confirmed_flush_lsn, safe_wal_size
    FROM pg_catalog.pg_replication_slots
), registered AS MATERIALIZED (
    SELECT n.slot_name, n.running, s.restart_lsn, s.safe_wal_size,
           CASE WHEN s.invalidation_reason IS NOT NULL OR s.wal_status='lost' THEN 'invalidated'
                WHEN n.slot_state <> 'ready' THEN 'unknown'
                WHEN s.slot_name IS NULL THEN 'missing'
                WHEN s.plugin IS DISTINCT FROM 'pgoutput' OR s.datoid IS DISTINCT FROM n.database_oid
                  OR s.temporary THEN 'invalid_binding'
                WHEN s.wal_status='unreserved' THEN 'unreserved'
                WHEN s.restart_lsn IS NULL OR s.confirmed_flush_lsn IS NULL
                  OR s.wal_status IS NULL THEN 'unknown'
                ELSE 'ready' END AS health
    FROM lake_replication.native_registration n
    LEFT JOIN slots s USING (slot_name)
), counts AS (
    SELECT count(*) AS native_registrations,
           count(*) FILTER (WHERE NOT running AND health IN ('ready','unreserved')) AS stopped_native_slots,
           count(*) FILTER (WHERE health='missing') AS missing_native_slots,
           count(*) FILTER (WHERE health='invalid_binding') AS invalid_native_bindings,
           count(*) FILTER (WHERE health='invalidated') AS invalidated_native_slots,
           count(*) FILTER (WHERE health='unknown') AS unknown_native_slots,
           min(safe_wal_size) FILTER (WHERE health IN ('ready','unreserved')) AS min_native_safe_wal_size
    FROM registered
), cluster_counts AS (
    SELECT count(*) AS cluster_slots,
           count(*) FILTER (WHERE slot_type='physical') AS physical_slots,
           count(*) FILTER (WHERE invalidation_reason IS NOT NULL OR wal_status='lost') AS invalidated_cluster_slots,
           count(*) FILTER (WHERE invalidation_reason IS NULL AND wal_status='unreserved') AS unreserved_cluster_slots,
           count(*) FILTER (WHERE invalidation_reason IS NULL AND wal_status IS DISTINCT FROM 'lost'
                            AND (restart_lsn IS NULL OR wal_status IS NULL)) AS unknown_cluster_slots,
           min(safe_wal_size) FILTER (WHERE invalidation_reason IS NULL AND wal_status IN ('reserved','extended','unreserved'))
               AS min_cluster_safe_wal_size
    FROM slots
), sample AS MATERIALIZED (
    SELECT CASE WHEN NOT pg_is_in_recovery() THEN pg_current_wal_insert_lsn() END AS current_lsn
), distances AS (
    SELECT sample.current_lsn, n.slot_name AS oldest_native_slot, n.restart_lsn AS oldest_native_restart_lsn,
           c.slot_name AS oldest_cluster_slot, c.slot_type AS oldest_cluster_slot_type,
           c.wal_status AS oldest_cluster_wal_status, c.restart_lsn AS oldest_cluster_restart_lsn,
           CASE WHEN sample.current_lsn >= n.restart_lsn
                THEN pg_wal_lsn_diff(sample.current_lsn,n.restart_lsn)::bigint END AS native_retained_wal_bytes,
           CASE WHEN sample.current_lsn >= c.restart_lsn
                THEN pg_wal_lsn_diff(sample.current_lsn,c.restart_lsn)::bigint END AS cluster_retained_wal_bytes
    FROM sample
    LEFT JOIN LATERAL (
        SELECT slot_name, restart_lsn FROM registered
        WHERE restart_lsn IS NOT NULL AND health IN ('ready','unreserved')
        ORDER BY restart_lsn, slot_name LIMIT 1
    ) n ON true
    LEFT JOIN LATERAL (
        SELECT slot_name, slot_type, wal_status, restart_lsn FROM slots
        WHERE restart_lsn IS NOT NULL AND invalidation_reason IS NULL
          AND wal_status IN ('reserved','extended','unreserved')
        ORDER BY restart_lsn, slot_name LIMIT 1
    ) c ON true
), pressure AS (
    SELECT distances.*, counts.*, cluster_counts.*, limits.warning_bytes, limits.critical_bytes,
           CASE WHEN current_lsn IS NULL THEN 'unknown'
                WHEN missing_native_slots + invalidated_native_slots + invalid_native_bindings > 0
                  OR invalidated_cluster_slots + unreserved_cluster_slots > 0
                  OR cluster_retained_wal_bytes >= limits.critical_bytes THEN 'critical'
                WHEN cluster_retained_wal_bytes >= limits.warning_bytes THEN 'warning'
                WHEN unknown_native_slots + unknown_cluster_slots > 0
                  OR (oldest_cluster_restart_lsn IS NOT NULL AND cluster_retained_wal_bytes IS NULL) THEN 'unknown'
                WHEN oldest_cluster_restart_lsn IS NULL THEN 'no_retention_observed'
                ELSE 'normal' END AS pressure_state
    FROM distances CROSS JOIN counts CROSS JOIN cluster_counts
    CROSS JOIN lake_replication.native_wal_pressure_limits limits
)
SELECT pressure.*,
       CASE WHEN current_lsn IS NULL THEN 'inspect slot retention on the primary'
            WHEN missing_native_slots + invalidated_native_slots + invalid_native_bindings > 0
                THEN 'inspect native subscription status and verify history before rebuilding explicitly'
            WHEN pressure_state='critical'
                THEN 'inspect slot health and publication, and check WAL filesystem headroom immediately'
            WHEN pressure_state='warning' THEN 'inspect the oldest slot and check WAL filesystem headroom'
            WHEN pressure_state='unknown' THEN 'check slot provisioning and inspect each slot with unknown retention'
       END AS recovery_action
FROM pressure;
REVOKE ALL ON lake_replication.native_wal_pressure FROM PUBLIC;
GRANT SELECT ON lake_replication.native_wal_pressure TO lake_replication_admin;
