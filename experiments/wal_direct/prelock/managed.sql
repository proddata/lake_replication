-- Install only in a disposable managed subscription while it is stopped.
-- psql control_schema and subscription_id are supplied by the harness.
BEGIN;
CREATE FUNCTION :"control_schema".lock_target(regclass) RETURNS void
AS '$libdir/pg_lake_table','lake_direct_lock_target' LANGUAGE C STRICT VOLATILE;
REVOKE ALL ON FUNCTION :"control_schema".lock_target(regclass) FROM PUBLIC;
ALTER FUNCTION :"control_schema".apply_payload(jsonb) RENAME TO prelock_apply_payload;

SELECT format($ddl$
CREATE FUNCTION %1$I.apply_payload(p_changes jsonb) RETURNS bigint
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $body$
DECLARE
    target regclass;
BEGIN
    PERFORM lake_replication.assert_native_worker(%2$s,
        current_setting('lake_replication.native_generation',true)::bigint);
    IF jsonb_typeof(p_changes) IS DISTINCT FROM 'array' OR jsonb_array_length(p_changes)>4096
       OR octet_length(p_changes::text)>8388608 THEN
        RAISE EXCEPTION 'invalid or oversized payload chunk';
    END IF;
    IF EXISTS (SELECT FROM %1$I.mapping m LEFT JOIN lake_replication.native_target_identity i
               ON i.target_oid=m.destination_relation AND i.subscription_id=%2$s
               WHERE i.target_oid IS NULL) THEN
        RAISE EXCEPTION 'native prelock target is outside the frozen ownership set' USING ERRCODE='42501';
    END IF;
    -- TRUNCATE acquires an access-exclusive relation lock. Leave those batches
    -- on the ordinary lock path instead of introducing a new lock order.
    IF EXISTS (SELECT FROM jsonb_array_elements(p_changes) c WHERE c->>'operation' IN ('update','delete'))
       AND NOT EXISTS (SELECT FROM jsonb_array_elements(p_changes) c WHERE c->>'operation'='truncate') THEN
        IF NOT lake_replication.lock_insert_group_targets(
            (SELECT array_agg(destination_relation) FROM %1$I.mapping)) THEN
            RAISE EXCEPTION 'native prelock target is outside the qualified subset';
        END IF;
        FOR target IN SELECT DISTINCT m.destination_relation::oid
            FROM jsonb_array_elements(p_changes) c JOIN %1$I.mapping m
            ON m.source_relation=(c->>'remote_relation_id')::oid
            WHERE c->>'operation' IN ('update','delete') ORDER BY 1
        LOOP
            PERFORM %1$I.lock_target(target);
        END LOOP;
    END IF;
    RETURN %1$I.prelock_apply_payload(p_changes);
END $body$;
REVOKE ALL ON FUNCTION %1$I.apply_payload(jsonb) FROM PUBLIC;
$ddl$, :'control_schema', :'subscription_id'::bigint) \gexec
COMMIT;
