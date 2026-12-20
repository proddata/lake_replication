-- Loaded only by the disposable experiment, after the keeper and copier claim.
CREATE TABLE __copy__.admission_limits (
    id boolean PRIMARY KEY CHECK (id),
    max_copies int NOT NULL CHECK (max_copies>=0),
    max_bytes bigint NOT NULL CHECK (max_bytes>=0)
);
INSERT INTO __copy__.admission_limits VALUES (true,1,64);

CREATE TABLE __copy__.admitted_attempt (
    attempt text PRIMARY KEY REFERENCES __copy__.keeper ON DELETE RESTRICT,
    charge_bytes bigint NOT NULL CHECK (charge_bytes>0)
);

CREATE FUNCTION __copy__.admit_keeper(p_attempt text,p_generation bigint,p_guard integer,
    p_exporter integer,p_source oid,p_snapshot text,p_lsn pg_lsn,p_retained name,p_temporary name,p_bytes bigint)
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    limits __copy__.admission_limits%ROWTYPE;
    active_copies bigint;
    active_bytes numeric;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'copy admission requires read committed' USING ERRCODE='25001';
    END IF;
    IF coalesce(p_bytes,0)<=0 THEN
        RAISE EXCEPTION 'invalid copy admission charge' USING ERRCODE='22023';
    END IF;
    SELECT * INTO STRICT limits FROM __copy__.admission_limits WHERE id FOR UPDATE;
    SELECT count(*),coalesce(sum(charge_bytes),0) INTO active_copies,active_bytes FROM __copy__.admitted_attempt;
    IF active_copies>=limits.max_copies THEN
        RAISE EXCEPTION 'active copy limit reached' USING ERRCODE='53000';
    END IF;
    IF active_bytes+p_bytes>limits.max_bytes THEN
        RAISE EXCEPTION 'active copy byte limit reached' USING ERRCODE='53000';
    END IF;

    PERFORM __copy__.register_attempt(p_attempt,p_generation,p_guard,p_exporter,p_source,
        p_snapshot,p_lsn,p_retained,p_temporary);
    INSERT INTO __copy__.admitted_attempt VALUES (p_attempt,p_bytes);
END $$;

CREATE FUNCTION __copy__.reap_copier(p_attempt text,p_generation bigint)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF NOT __copy__.check_attempt(p_attempt,p_generation) THEN RETURN false; END IF;
    -- Leave the epoch behind as a tombstone so replacing a dead copier
    -- cannot reuse an earlier attachment generation.
    PERFORM pg_stat_clear_snapshot();
    UPDATE __copy__.copier_claim c SET pid=0
    WHERE c.attempt=p_attempt AND c.generation=p_generation AND c.pid<>0
      AND NOT EXISTS (SELECT FROM pg_stat_activity a WHERE a.pid=c.pid AND a.backend_start=c.started_at);
    RETURN FOUND;
END $$;

CREATE FUNCTION __copy__.reconcile_keeper(p_attempt text,p_generation bigint)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    k __copy__.keeper%ROWTYPE;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'copy reconciliation requires read committed' USING ERRCODE='25001';
    END IF;
    PERFORM FROM __copy__.admission_limits WHERE id FOR UPDATE;
    PERFORM FROM __copy__.admitted_attempt WHERE attempt=p_attempt;
    IF NOT FOUND THEN RETURN false; END IF;
    PERFORM __copy__.check_attempt(p_attempt,p_generation);
    SELECT * INTO STRICT k FROM __copy__.keeper WHERE attempt=p_attempt;
    IF k.invalidated IS NULL OR k.generation IS DISTINCT FROM p_generation THEN RETURN false; END IF;
    PERFORM pg_stat_clear_snapshot();
    IF EXISTS (SELECT FROM pg_stat_activity a
        WHERE (a.pid,a.backend_start) IN ((k.guard_pid,k.guard_started),(k.exporter_pid,k.exporter_started))) THEN
        RETURN false;
    END IF;

    DELETE FROM __copy__.staged WHERE attempt=p_attempt;
    DELETE FROM __copy__.receipts WHERE attempt=p_attempt;
    DELETE FROM __copy__.progress WHERE attempt=p_attempt;
    DELETE FROM __copy__.admitted_attempt WHERE attempt=p_attempt;
    DELETE FROM __copy__.keeper WHERE attempt=p_attempt;
    RETURN true;
END $$;

REVOKE ALL ON ALL FUNCTIONS IN SCHEMA __copy__ FROM PUBLIC;
