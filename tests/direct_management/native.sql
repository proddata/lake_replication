-- Disposable single-stream lifecycle overlay. The existing prototype still
-- owns its slot and mapping. Install after experiments/wal_direct/install.sql.
BEGIN;
CREATE TABLE lake_direct.lifecycle (
    id integer PRIMARY KEY REFERENCES lake_direct.stream(id),
    generation bigint NOT NULL CHECK (generation > 0),
    running boolean NOT NULL
);
INSERT INTO lake_direct.lifecycle VALUES (1, 1, true);

CREATE FUNCTION lake_direct.transition(p_generation bigint, p_running boolean)
RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,lake_direct AS $$
DECLARE next_generation bigint;
BEGIN
    UPDATE lake_direct.lifecycle SET generation=generation+1, running=p_running
    WHERE id=1 AND generation=p_generation AND running<>p_running
    RETURNING generation INTO next_generation;
    IF NOT FOUND THEN RAISE EXCEPTION 'stale lifecycle transition'; END IF;
    RETURN next_generation;
END $$;

ALTER FUNCTION lake_direct.publish(pg_lsn,pg_lsn,pg_lsn,jsonb,bigint) RENAME TO publish_unmanaged;
CREATE FUNCTION lake_direct.publish(pg_lsn,pg_lsn,pg_lsn,jsonb,bigint)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,lake_direct AS $$
BEGIN
    PERFORM FROM lake_direct.lifecycle WHERE id=1 AND running
        AND generation=current_setting('lake_direct.generation',true)::bigint
        FOR SHARE NOWAIT;
    IF NOT FOUND THEN RAISE EXCEPTION 'direct publication generation is stopped or stale'; END IF;
    RETURN lake_direct.publish_unmanaged($1,$2,$3,$4,$5);
END $$;
REVOKE ALL ON FUNCTION lake_direct.transition(bigint,boolean),
    lake_direct.publish(pg_lsn,pg_lsn,pg_lsn,jsonb,bigint) FROM PUBLIC;
COMMIT;
