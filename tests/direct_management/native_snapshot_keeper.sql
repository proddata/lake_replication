-- Loaded only by the isolated fixture, after the private chunk functions.
CREATE TABLE __copy__.keeper (
    attempt text PRIMARY KEY,
    generation bigint NOT NULL,
    current_generation bigint NOT NULL,
    guard_pid integer NOT NULL,
    guard_started timestamptz NOT NULL,
    guard_xact text NOT NULL,
    exporter_pid integer NOT NULL,
    exporter_started timestamptz NOT NULL,
    source oid NOT NULL,
    snapshot_name text NOT NULL,
    consistent_lsn pg_lsn NOT NULL,
    retained_slot name NOT NULL,
    temporary_slot name NOT NULL,
    invalidated text
);

CREATE FUNCTION __copy__.register_attempt(p_attempt text,p_generation bigint,p_guard integer,
    p_exporter integer,p_source oid,p_snapshot text,p_lsn pg_lsn,p_retained name,p_temporary name)
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM pg_stat_clear_snapshot();
    INSERT INTO __copy__.keeper (attempt,generation,current_generation,guard_pid,guard_started,guard_xact,
        exporter_pid,exporter_started,source,snapshot_name,consistent_lsn,retained_slot,temporary_slot)
    SELECT p_attempt,p_generation,p_generation,g.pid,g.backend_start,l.virtualtransaction,
        e.pid,e.backend_start,p_source,p_snapshot,p_lsn,p_retained,p_temporary
    FROM pg_stat_activity g JOIN pg_stat_activity e ON e.datid=g.datid
    JOIN pg_locks l ON l.pid=g.pid AND l.database=g.datid
    JOIN pg_replication_slots t ON t.slot_name=p_temporary AND t.datoid=g.datid
    JOIN pg_replication_slots r ON r.slot_name=p_retained AND r.datoid=g.datid
    WHERE g.pid=p_guard AND e.pid=p_exporter AND g.datname=current_database() AND e.backend_type='walsender'
      AND g.usesysid=session_user::regrole::oid AND e.usesysid=g.usesysid
      AND l.locktype='relation' AND l.relation=p_source AND l.granted AND l.mode='AccessShareLock'
      AND t.active_pid=e.pid AND t.temporary AND t.plugin='pgoutput'
      AND t.confirmed_flush_lsn=p_lsn AND t.restart_lsn<=p_lsn AND t.invalidation_reason IS NULL
      AND NOT r.temporary AND NOT r.active AND r.plugin='pgoutput' AND r.invalidation_reason IS NULL
      AND r.restart_lsn<=p_lsn AND r.confirmed_flush_lsn<=p_lsn;
    IF NOT FOUND THEN RAISE EXCEPTION 'snapshot keeper identity does not match live state'; END IF;
    INSERT INTO __copy__.progress (id,attempt) VALUES (true,p_attempt);
END $$;

CREATE FUNCTION __copy__.check_attempt(p_attempt text,p_generation bigint)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    k __copy__.keeper%ROWTYPE;
    failure text;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'snapshot keeper requires read committed control state' USING ERRCODE='25001';
    END IF;
    SELECT * INTO STRICT k FROM __copy__.keeper WHERE attempt=p_attempt FOR UPDATE;
    IF k.invalidated IS NOT NULL THEN RETURN false; END IF;
    PERFORM pg_stat_clear_snapshot();
    IF k.generation IS DISTINCT FROM p_generation THEN RETURN false; END IF;
    IF k.current_generation<>k.generation THEN
        failure := 'generation';
    ELSIF NOT EXISTS (SELECT FROM pg_stat_activity g JOIN pg_locks l ON l.pid=g.pid AND l.database=g.datid
        WHERE g.pid=k.guard_pid AND g.backend_start=k.guard_started AND g.datname=current_database()
          AND l.locktype='relation' AND l.relation=k.source AND l.granted AND l.mode='AccessShareLock'
          AND l.virtualtransaction=k.guard_xact) THEN
        failure := 'guard';
    ELSIF NOT EXISTS (SELECT FROM pg_stat_activity e JOIN pg_replication_slots t ON t.datoid=e.datid
        WHERE e.pid=k.exporter_pid AND e.backend_start=k.exporter_started AND e.datname=current_database()
          AND e.backend_type='walsender' AND t.slot_name=k.temporary_slot AND t.active_pid=e.pid
          AND t.temporary AND t.plugin='pgoutput' AND t.confirmed_flush_lsn=k.consistent_lsn
          AND t.restart_lsn<=k.consistent_lsn AND t.invalidation_reason IS NULL) THEN
        failure := 'exporter';
    ELSIF NOT EXISTS (SELECT FROM pg_replication_slots r
        WHERE r.slot_name=k.retained_slot AND r.database=current_database() AND r.plugin='pgoutput'
          AND NOT r.temporary AND NOT r.active AND r.invalidation_reason IS NULL
          AND r.restart_lsn<=k.consistent_lsn AND r.confirmed_flush_lsn<=k.consistent_lsn) THEN
        failure := 'retained slot';
    END IF;
    IF failure IS NULL THEN RETURN true; END IF;
    UPDATE __copy__.keeper SET invalidated=failure WHERE attempt=p_attempt;
    RETURN false;
END $$;

CREATE FUNCTION __copy__.stage_kept_chunk(p_attempt text,p_generation bigint,p_chunk int,p_after bigint,p_rows jsonb)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF NOT __copy__.check_attempt(p_attempt,p_generation) THEN RETURN false; END IF;
    PERFORM __copy__.stage_chunk(p_attempt,p_chunk,p_after,p_rows);
    RETURN true;
END $$;

REVOKE ALL ON ALL FUNCTIONS IN SCHEMA __copy__ FROM PUBLIC;
