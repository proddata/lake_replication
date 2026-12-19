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
