-- Disposable extension of native.sql. Each generation gets a separate login.
BEGIN;
CREATE ROLE direct_sink_1 LOGIN;
CREATE ROLE direct_sink_3 LOGIN;
CREATE ROLE direct_source LOGIN REPLICATION;
CREATE ROLE direct_unbound LOGIN;
CREATE TABLE lake_direct.worker_generation (
    worker regrole PRIMARY KEY,
    generation bigint UNIQUE NOT NULL CHECK (generation > 0)
);
INSERT INTO lake_direct.worker_generation VALUES ('direct_sink_1',1), ('direct_sink_3',3);
CREATE OR REPLACE FUNCTION lake_direct.publish(pg_lsn,pg_lsn,pg_lsn,jsonb,bigint)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,lake_direct,pg_temp AS $$
BEGIN
    PERFORM FROM lake_direct.lifecycle s JOIN lake_direct.worker_generation w USING(generation)
    WHERE s.id=1 AND s.running AND w.worker=session_user::regrole FOR SHARE OF s NOWAIT;
    IF NOT FOUND THEN RAISE EXCEPTION 'direct publication generation is stopped or stale'; END IF;
    RETURN lake_direct.publish_unmanaged($1,$2,$3,$4,$5);
END $$;
GRANT USAGE ON SCHEMA lake_direct TO direct_sink_1,direct_sink_3,direct_unbound;
GRANT SELECT(id,slot_name,publication,system_identifier,database_oid,timeline,published_lsn,commits,replay_lsn)
    ON lake_direct.stream TO direct_sink_1,direct_sink_3;
GRANT SELECT(source_relation,descriptor) ON lake_direct.mapping TO direct_sink_1,direct_sink_3;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system(), pg_catalog.pg_control_checkpoint()
    TO direct_sink_1,direct_sink_3;
GRANT EXECUTE ON FUNCTION lake_direct.publish(pg_lsn,pg_lsn,pg_lsn,jsonb,bigint)
    TO direct_sink_1,direct_sink_3,direct_unbound;
COMMIT;
