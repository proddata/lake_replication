-- Publication holds a shared registration lock. Sample the service row instead.
ALTER TABLE lake_replication.service_status
    ADD COLUMN native_sample_generation bigint,
    ADD COLUMN native_sample_pid bigint,
    ADD COLUMN native_sample_rss_bytes bigint,
    ADD COLUMN native_sample_at timestamptz,
    ADD COLUMN native_spill_generation bigint,
    ADD COLUMN native_spill_supervisor_pid bigint,
    ADD COLUMN native_spill_child_pid bigint,
    ADD COLUMN native_spill_sample_at timestamptz,
    ADD COLUMN native_spill_sample jsonb;

CREATE FUNCTION lake_replication.sample_native_worker(
    p_subscription bigint, p_generation bigint, p_supervisor bigint, p_child bigint, p_rss bigint
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    sampled_at timestamptz;
BEGIN
    PERFORM FROM lake_replication.service_status
    WHERE subscription_id=p_subscription AND desired_state='running' AND supervisor_pid=p_supervisor
    FOR NO KEY UPDATE SKIP LOCKED;
    IF FOUND AND lake_replication.native_control_admitted(p_subscription,p_generation) THEN
        sampled_at := clock_timestamp();
        UPDATE lake_replication.service_status
        SET native_sample_generation=p_generation, native_sample_pid=p_child,
            native_sample_rss_bytes=p_rss, native_sample_at=sampled_at, heartbeat_at=sampled_at,
            -- The supervisor adds the matching spill sample in this transaction
            -- only for a streaming child. A new ordinary child clears old data.
            native_spill_generation=NULL, native_spill_supervisor_pid=NULL,
            native_spill_child_pid=NULL, native_spill_sample_at=NULL, native_spill_sample=NULL
        WHERE subscription_id=p_subscription;
    END IF;
EXCEPTION WHEN lock_not_available THEN
    RETURN;
END $$;
REVOKE ALL ON FUNCTION lake_replication.sample_native_worker(bigint,bigint,bigint,bigint,bigint) FROM PUBLIC;

CREATE FUNCTION lake_replication.sample_native_spill(
    p_subscription bigint, p_generation bigint, p_supervisor bigint, p_child bigint, p_sample jsonb
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    sample_keys constant text[] := ARRAY[
        'device','charged_bytes','abandoned_bytes','reservations','filesystem_charged_bytes',
        'filesystem_abandoned_bytes','filesystem_limit_bytes','subscription_limit_bytes',
        'available_bytes','available_inodes','min_free_bytes'
    ];
BEGIN
    IF p_child IS NULL OR p_child <= 0 THEN
        RAISE EXCEPTION 'invalid native spill child PID' USING ERRCODE='22023';
    END IF;
    IF p_sample IS NOT NULL THEN
        IF jsonb_typeof(p_sample) <> 'object' OR NOT p_sample ?& sample_keys
           OR p_sample - (sample_keys || ARRAY['extent_bytes']) <> '{}'::jsonb THEN
            RAISE EXCEPTION 'invalid native spill sample fields' USING ERRCODE='22023';
        END IF;
        IF EXISTS (SELECT FROM jsonb_each(p_sample)
                   WHERE jsonb_typeof(value) <> 'number'
                      OR value #>> '{}' !~ '^(0|[1-9][0-9]{0,19})$'
                      OR value > '18446744073709551615'::jsonb) THEN
            RAISE EXCEPTION 'invalid native spill sample value' USING ERRCODE='22023';
        END IF;
    END IF;

    -- Require a worker heartbeat from this child after the latest service transition.
    PERFORM FROM lake_replication.service_status
    WHERE subscription_id=p_subscription AND desired_state='running' AND state='running'
      AND supervisor_pid=p_supervisor AND native_sample_generation=p_generation
      AND native_sample_pid=p_child AND native_sample_at >= started_at AND native_sample_at >= heartbeat_at
    FOR NO KEY UPDATE SKIP LOCKED;
    IF FOUND AND lake_replication.native_control_admitted(p_subscription,p_generation) THEN
        UPDATE lake_replication.service_status
        SET native_spill_generation=CASE WHEN p_sample IS NOT NULL THEN p_generation END,
            native_spill_supervisor_pid=CASE WHEN p_sample IS NOT NULL THEN p_supervisor END,
            native_spill_child_pid=CASE WHEN p_sample IS NOT NULL THEN p_child END,
            native_spill_sample_at=CASE WHEN p_sample IS NOT NULL THEN clock_timestamp() END,
            native_spill_sample=p_sample
        WHERE subscription_id=p_subscription;
    END IF;
EXCEPTION WHEN lock_not_available THEN
    RETURN;
END $$;
REVOKE ALL ON FUNCTION lake_replication.sample_native_spill(bigint,bigint,bigint,bigint,jsonb) FROM PUBLIC;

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
    WHERE subscription_id=p_subscription FOR NO KEY UPDATE;
    IF NOT FOUND THEN RETURN; END IF;
    UPDATE lake_replication.worker_launch_config SET native_failure='startup_failed'
    WHERE subscription_id=p_subscription AND config_generation=p_generation AND desired_state='running'
      AND publication_mode='native' AND native_failure IS NULL;
    IF FOUND THEN
        PERFORM lake_replication.report_service_failure(p_subscription,
            'managed native supervisor could not start or exited before reporting recovery',NULL);
        UPDATE lake_replication.service_status SET desired_state='running', state='error', supervisor_pid=NULL
        WHERE subscription_id=p_subscription;
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.park_native_startup_failure(bigint,bigint) FROM PUBLIC;

-- Read only the singleton receipt belonging to a registered, provider-owned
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
    SELECT n.subscription_id, s.subscription_name, n.publication_strategy, n.snapshot_mode, n.schema_evolution, n.generation,
           n.running, l.native_failure, ss.state AS service_state, ss.supervisor_pid,
           ss.total_failures, ss.consecutive_failures, ss.last_error, ss.next_retry_at,
           ss.native_sample_generation, ss.native_sample_pid, ss.native_sample_rss_bytes, ss.native_sample_at,
           -- The receipt and generated control schemas share the provider owner.
           (ss.native_spill_sample IS NOT NULL OR EXISTS (
               SELECT FROM pg_proc p
               JOIN pg_namespace ns ON ns.oid=p.pronamespace
               JOIN pg_proc receipt ON receipt.oid='lake_replication.native_receipt(pg_catalog.int8)'::pg_catalog.regprocedure
                                  AND receipt.proowner=ns.nspowner
               WHERE ns.oid=n.control_namespace AND ns.nspname='lake_direct_' || n.subscription_id
                 AND p.proowner=ns.nspowner
                 AND p.proname='stream_settings' AND p.pronargs=0 AND p.prokind='f'
                 AND NOT p.proretset AND p.prorettype='pg_catalog.jsonb'::regtype
           )) AS streaming_enabled,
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
            ELSE NULL END AS recovery_action,
       keeper.state AS snapshot_keeper_state,
       keeper.age_seconds AS snapshot_keeper_age_seconds,
       coalesce(keeper.state='cleanup_waiting',false) AS snapshot_cleanup_waiting,
       spill.state AS spill_sample_state,
       spill.sample_at AS spill_sample_at,
       metrics.device AS spill_device,
       metrics.charged_bytes AS spill_charged_bytes,
       metrics.abandoned_bytes AS spill_abandoned_bytes,
       metrics.reservations AS spill_reservations,
       metrics.filesystem_charged_bytes AS spill_filesystem_charged_bytes,
       metrics.filesystem_abandoned_bytes AS spill_filesystem_abandoned_bytes,
       metrics.filesystem_limit_bytes AS spill_filesystem_limit_bytes,
       metrics.subscription_limit_bytes AS spill_subscription_limit_bytes,
       metrics.available_bytes AS spill_available_bytes,
       metrics.available_inodes AS spill_available_inodes,
       metrics.min_free_bytes AS spill_min_free_bytes,
       metrics.extent_bytes AS spill_extent_bytes
FROM pressure
LEFT JOIN LATERAL (
    SELECT CASE WHEN k.released_at IS NOT NULL THEN 'dispatch_pending'
                WHEN k.activated OR k.invalidation_reason IS NOT NULL OR NOT pressure.running
                  OR k.generation <> pressure.generation OR reservation.attempt_id IS NULL THEN 'cleanup_waiting'
                WHEN k.consistent_lsn IS NULL THEN 'admitted'
                ELSE 'copying' END AS state,
           greatest(0, floor(extract(epoch FROM statement_timestamp() -
               coalesce(k.released_at,k.admitted_at))))::bigint AS age_seconds
    FROM lake_replication.native_snapshot_keepers k
    LEFT JOIN lake_replication.native_snapshot_reservations reservation
      ON (reservation.subscription_id,reservation.attempt_id,reservation.generation)=
         (k.subscription_id,k.attempt_id,k.generation)
    WHERE k.subscription_id=pressure.subscription_id
      AND (k.released_at IS NULL OR (k.activated AND k.dispatch_verified_at IS NULL))
    ORDER BY k.released_at IS NULL DESC, k.attempt_id DESC LIMIT 1
) keeper ON true
JOIN LATERAL (
    SELECT CASE WHEN ss.native_spill_sample IS NULL THEN 'unavailable'
                WHEN pressure.running AND ss.desired_state='running' AND ss.state='running'
                  AND ss.native_spill_generation=pressure.generation
                  AND ss.native_spill_supervisor_pid=ss.supervisor_pid
                  AND ss.native_spill_child_pid=ss.native_sample_pid
                  AND ss.native_sample_generation=ss.native_spill_generation
                  -- The launch heartbeat also fences the gap before a replacement child's first sample.
                  AND ss.native_spill_sample_at >= greatest(ss.started_at,ss.heartbeat_at,ss.native_sample_at)
                  AND ss.native_spill_sample_at >= statement_timestamp() - interval '30 seconds' THEN 'current'
                ELSE 'stale' END AS state,
           ss.native_spill_sample_at AS sample_at, ss.native_spill_sample AS payload
    FROM lake_replication.service_status ss
    WHERE ss.subscription_id=pressure.subscription_id
) spill ON true
LEFT JOIN LATERAL jsonb_to_record(CASE WHEN spill.state='current' THEN spill.payload END) AS metrics (
    device numeric, charged_bytes numeric, abandoned_bytes numeric, reservations numeric,
    filesystem_charged_bytes numeric, filesystem_abandoned_bytes numeric, filesystem_limit_bytes numeric,
    subscription_limit_bytes numeric, available_bytes numeric, available_inodes numeric, min_free_bytes numeric,
    extent_bytes numeric
) ON true;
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
