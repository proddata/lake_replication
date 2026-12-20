-- Private fixture. The controller owns this table and the underlying keeper.
CREATE TABLE __copy__.copier_claim (
    attempt text PRIMARY KEY REFERENCES __copy__.keeper ON DELETE CASCADE,
    generation bigint NOT NULL,
    epoch bigint NOT NULL,
    login oid NOT NULL,
    pid integer NOT NULL,
    started_at timestamptz NOT NULL
);

CREATE FUNCTION __copy__.attach_copier(p_attempt text,p_generation bigint,p_previous bigint,p_login oid,p_pid integer)
RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    current_epoch bigint;
    attachment_start timestamptz;
BEGIN
    IF NOT __copy__.check_attempt(p_attempt,p_generation) THEN RETURN NULL; END IF;
    SELECT epoch INTO current_epoch FROM __copy__.copier_claim WHERE attempt=p_attempt FOR UPDATE;
    IF current_epoch IS DISTINCT FROM p_previous THEN
        RAISE EXCEPTION 'copier replacement boundary changed' USING ERRCODE='55000';
    END IF;
    SELECT a.backend_start INTO attachment_start FROM pg_stat_activity a JOIN pg_roles r ON r.oid=a.usesysid
    WHERE a.pid=p_pid AND a.usesysid=p_login AND a.datname=current_database()
      AND a.backend_type='client backend' AND NOT r.rolsuper AND NOT r.rolreplication;
    IF NOT FOUND THEN RAISE EXCEPTION 'copier login or backend does not match' USING ERRCODE='42501'; END IF;
    INSERT INTO __copy__.copier_claim VALUES
       (p_attempt,p_generation,coalesce(current_epoch,0)+1,p_login,p_pid,attachment_start)
    ON CONFLICT (attempt) DO UPDATE SET generation=excluded.generation,epoch=excluded.epoch,
        login=excluded.login,pid=excluded.pid,started_at=excluded.started_at
    RETURNING epoch INTO current_epoch;
    RETURN current_epoch;
END $$;

CREATE FUNCTION __copy__.assert_copier(p_attempt text,p_generation bigint,p_epoch bigint)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    -- Every entry acquires keeper first and then copier claim. Refuse an
    -- unauthenticated caller before updating any attempt health state.
    PERFORM FROM __copy__.keeper WHERE attempt=p_attempt FOR UPDATE;
    PERFORM pg_stat_clear_snapshot();
    PERFORM FROM __copy__.copier_claim c JOIN pg_stat_activity a ON a.pid=c.pid AND a.backend_start=c.started_at
    WHERE c.attempt=p_attempt AND c.generation=p_generation AND c.epoch=p_epoch
      AND c.login=session_user::regrole::oid AND a.pid=pg_backend_pid()
    FOR UPDATE OF c;
    IF NOT FOUND THEN RAISE EXCEPTION 'copier does not own this attempt attachment' USING ERRCODE='42501'; END IF;
    RETURN __copy__.check_attempt(p_attempt,p_generation);
END $$;

CREATE FUNCTION __copy__.copier_boundary(p_attempt text,p_generation bigint,p_epoch bigint)
RETURNS jsonb LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF NOT __copy__.assert_copier(p_attempt,p_generation,p_epoch) THEN RETURN NULL; END IF;
    RETURN (SELECT jsonb_build_array(p.next_chunk,p.after_key,p.complete,k.snapshot_name)
        FROM __copy__.progress p JOIN __copy__.keeper k USING(attempt) WHERE p.attempt=p_attempt);
END $$;

CREATE FUNCTION __copy__.stage_claimed_chunk(p_attempt text,p_generation bigint,p_epoch bigint,p_chunk int,p_after bigint,p_rows jsonb)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF NOT __copy__.assert_copier(p_attempt,p_generation,p_epoch) THEN RETURN false; END IF;
    PERFORM __copy__.stage_chunk(p_attempt,p_chunk,p_after,p_rows);
    RETURN true;
END $$;

REVOKE ALL ON ALL FUNCTIONS IN SCHEMA __copy__ FROM PUBLIC;
