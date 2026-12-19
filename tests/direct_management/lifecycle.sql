-- Private N9 fixture. Use a fresh disposable cluster for each run.
-- The effect ledger stands in for native table changes in the same transaction.
BEGIN;
CREATE ROLE direct_a LOGIN;
CREATE ROLE direct_b LOGIN;
CREATE SCHEMA lifecycle;
REVOKE ALL ON SCHEMA lifecycle FROM PUBLIC;
SET LOCAL search_path=pg_catalog,lifecycle,pg_temp;
CREATE TABLE lifecycle.service (
    id bigint PRIMARY KEY,
    running boolean NOT NULL
);
CREATE TABLE lifecycle.launch (
    id bigint PRIMARY KEY REFERENCES service,
    generation bigint NOT NULL CHECK (generation > 0),
    running boolean NOT NULL,
    worker regrole NOT NULL,
    stream_id bigint UNIQUE NOT NULL
);
CREATE TABLE lifecycle.progress (
    id bigint PRIMARY KEY REFERENCES launch,
    published pg_lsn NOT NULL,
    replay pg_lsn NOT NULL CHECK (replay <= published)
);
CREATE TABLE lifecycle.effect (
    id bigint REFERENCES progress,
    boundary pg_lsn,
    PRIMARY KEY (id, boundary)
);
INSERT INTO service VALUES (1,true),(2,true);
INSERT INTO launch VALUES (1,1,true,'direct_a',101),(2,1,true,'direct_b',102);
INSERT INTO progress VALUES (1,'0/10','0/10'),(2,'0/20','0/20');

-- Follow service -> launch -> progress lock order in migration 0028.
-- Stop waits for an in-flight commit. Workers fail fast while stop owns the row.
CREATE FUNCTION lifecycle.transition(p_id bigint, expected bigint, start_worker boolean)
RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,lifecycle,pg_temp AS $$
DECLARE next_generation bigint;
BEGIN
    PERFORM FROM service WHERE id=p_id AND running <> start_worker FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'invalid transition' USING ERRCODE='55000'; END IF;
    UPDATE launch SET running=start_worker, generation=generation+1
        WHERE id=p_id AND running <> start_worker AND generation=expected
        RETURNING generation INTO next_generation;
    IF NOT FOUND THEN RAISE EXCEPTION 'stale transition' USING ERRCODE='55000'; END IF;
    UPDATE service SET running=start_worker WHERE id=p_id;
    RETURN next_generation;
END $$;

CREATE FUNCTION lifecycle.advance(p_id bigint, p_generation bigint, p_stream bigint,
    prior_end pg_lsn, prior_floor pg_lsn, next_end pg_lsn, next_floor pg_lsn)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,lifecycle,pg_temp AS $$
DECLARE enabled boolean;
BEGIN
    SELECT running INTO enabled FROM service WHERE id=p_id FOR KEY SHARE NOWAIT;
    IF enabled IS NOT TRUE THEN RAISE EXCEPTION 'stopped' USING ERRCODE='55000'; END IF;
    PERFORM FROM launch WHERE id=p_id AND running AND generation=p_generation
        AND stream_id=p_stream AND worker=session_user::regrole FOR SHARE NOWAIT;
    IF NOT FOUND THEN RAISE EXCEPTION 'fenced' USING ERRCODE='55000'; END IF;
    UPDATE progress SET published=next_end, replay=next_floor
        WHERE id=p_id AND published=prior_end AND replay=prior_floor
          AND next_end >= prior_end AND next_floor >= prior_floor;
    IF NOT FOUND THEN RAISE EXCEPTION 'stale position' USING ERRCODE='40001'; END IF;
    IF next_end > prior_end THEN
        INSERT INTO effect VALUES (p_id, next_end);
    END IF;
END $$;
REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA lifecycle FROM PUBLIC;
GRANT USAGE ON SCHEMA lifecycle TO direct_a, direct_b;
GRANT EXECUTE ON FUNCTION lifecycle.advance(bigint,bigint,bigint,pg_lsn,pg_lsn,pg_lsn,pg_lsn)
    TO direct_a, direct_b;
COMMIT;
