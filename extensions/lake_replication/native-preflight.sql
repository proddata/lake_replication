-- Advisory measurement on a single statement snapshot. The worker rechecks
-- the actual exported snapshot and holds its own admission and DDL fences.
GRANT EXECUTE ON FUNCTION lake_replication.native_publication_tables(oid,name)
    TO lake_replication_admin;

CREATE FUNCTION lake_replication.native_snapshot_source_tables(p_publication text)
RETURNS oid[] LANGUAGE plpgsql STABLE SECURITY INVOKER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    tables oid[];
BEGIN
    SELECT lake_replication.native_publication_tables(p.oid,p.pubname) INTO tables
    FROM pg_publication p WHERE p.pubname::text=p_publication;
    IF coalesce(cardinality(tables),0) NOT BETWEEN 1 AND 32 THEN
        RAISE EXCEPTION 'expected an explicit unfiltered full-operation publication with 1 to 32 tables'
            USING ERRCODE='22023';
    END IF;
    RETURN tables;
END $$;
REVOKE ALL ON FUNCTION lake_replication.native_snapshot_source_tables(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.native_snapshot_source_tables(text) TO lake_replication_admin;

-- Inspect the source catalog checks in the managed rendering of
-- experiments/wal_direct/install.sql, without reading source rows or targets.
CREATE FUNCTION lake_replication.inspect_native_snapshot_schema(p_publication text)
RETURNS TABLE (source_oid oid, source_schema name, source_table name,
               table_issues text[], column_issues jsonb)
LANGUAGE plpgsql STABLE SECURITY INVOKER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    tables oid[] := lake_replication.native_snapshot_source_tables(p_publication);
BEGIN
    RETURN QUERY
    SELECT c.oid, n.nspname, c.relname,
           array_remove(ARRAY[
               CASE WHEN n.nspname IN ('lake_replication','pg_catalog','information_schema') THEN 'reserved_source_schema' END,
               CASE WHEN c.relkind<>'r' THEN 'non_ordinary_table' END,
               CASE WHEN c.relrowsecurity OR c.relforcerowsecurity THEN 'row_security' END,
               CASE WHEN EXISTS (SELECT FROM pg_inherits WHERE inhrelid=c.oid OR inhparent=c.oid) THEN 'inheritance' END,
               CASE WHEN c.relreplident NOT IN ('d','i','f') OR
                         (c.relreplident='d' AND NOT EXISTS (SELECT FROM pg_index WHERE indrelid=c.oid AND indisprimary))
                    THEN 'unsupported_replica_identity' END,
               CASE WHEN columns.column_count=0 THEN 'empty_row_type' END,
               CASE WHEN count(*) OVER (PARTITION BY c.relname)>1 THEN 'duplicate_mirror_name' END
           ],NULL), columns.issues
    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
    CROSS JOIN LATERAL (
        SELECT count(*) AS column_count,
               coalesce(jsonb_object_agg(a.attname,checks.issues)
                   FILTER (WHERE cardinality(checks.issues)>0),'{}'::jsonb) AS issues
        FROM pg_attribute a JOIN pg_type t ON t.oid=a.atttypid
        CROSS JOIN LATERAL (
            SELECT array_remove(ARRAY[
                CASE WHEN a.attgenerated<>'' THEN 'generated_column' END,
                CASE WHEN a.attidentity<>'' THEN 'identity_column' END,
                CASE WHEN a.attcollation<>t.typcollation THEN 'nondefault_collation' END,
                CASE WHEN a.atttypid='numeric'::regtype AND
                          (a.atttypmod<4 OR ((a.atttypmod-4)>>16) NOT BETWEEN 1 AND 38
                           OR ((a.atttypmod-4)&2047)>((a.atttypmod-4)>>16))
                     THEN 'unsupported_numeric_typmod' END,
                CASE WHEN a.atttypid<>ALL(ARRAY['bool'::regtype,'int2'::regtype,'int4'::regtype,'int8'::regtype,
                         'float4'::regtype,'float8'::regtype,'numeric'::regtype,'text'::regtype,'varchar'::regtype,
                         'bpchar'::regtype,'bytea'::regtype,'date'::regtype,'timestamp'::regtype,'timestamptz'::regtype,
                         'uuid'::regtype,'jsonb'::regtype]::oid[]) THEN 'unsupported_type' END
            ],NULL) AS issues
        ) checks
        WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
    ) columns
    WHERE c.oid=ANY(tables)
    ORDER BY c.oid;
END $$;
REVOKE ALL ON FUNCTION lake_replication.inspect_native_snapshot_schema(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.inspect_native_snapshot_schema(text) TO lake_replication_admin;

CREATE FUNCTION lake_replication.measure_native_snapshot(
    p_publication text, p_max_rows bigint DEFAULT 100000, p_max_bytes bigint DEFAULT 67108864
) RETURNS TABLE (table_count integer, estimated_copy_bytes bigint,
                 measured_rows bigint, measured_input_bytes bigint, input_status text)
LANGUAGE plpgsql STABLE SECURITY INVOKER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    tables oid[];
    source record;
    row_bytes integer;
BEGIN
    IF p_max_rows IS NULL OR p_max_rows NOT BETWEEN 1 AND 100000
       OR p_max_bytes IS NULL OR p_max_bytes NOT BETWEEN 1 AND 67108864 THEN
        RAISE EXCEPTION 'invalid bounded snapshot input limits' USING ERRCODE='22023';
    END IF;
    tables := lake_replication.native_snapshot_source_tables(p_publication);
    table_count := cardinality(tables);
    IF EXISTS (SELECT FROM pg_class c WHERE c.oid=ANY(tables)
               AND (c.relkind<>'r' OR c.relrowsecurity OR c.relforcerowsecurity)) THEN
        RAISE EXCEPTION 'snapshot measurement requires ordinary tables without row security'
            USING ERRCODE='22023';
    END IF;
    SELECT sum(pg_table_size(c.oid)) INTO estimated_copy_bytes FROM pg_class c WHERE c.oid=ANY(tables);
    IF estimated_copy_bytes IS NULL THEN
        RAISE EXCEPTION 'snapshot source size is unavailable' USING ERRCODE='55000';
    END IF;
    measured_rows := 0;
    measured_input_bytes := 0;
    input_status := 'within_limits';
    FOR source IN SELECT c.relname,n.nspname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                  WHERE c.oid=ANY(tables) ORDER BY c.oid LOOP
        -- Match the bootstrap JSONB representation, including column names.
        FOR row_bytes IN EXECUTE format(
            'SELECT pg_column_size(to_jsonb(t)) FROM (SELECT * FROM ONLY %I.%I LIMIT $1) t',
            source.nspname,source.relname) USING p_max_rows-measured_rows+1 LOOP
            measured_rows := measured_rows+1;
            measured_input_bytes := measured_input_bytes+row_bytes;
            IF measured_rows>p_max_rows OR measured_input_bytes>p_max_bytes THEN
                input_status := CASE WHEN measured_rows>p_max_rows THEN 'row_limit' ELSE 'byte_limit' END;
                RETURN NEXT;
                RETURN;
            END IF;
        END LOOP;
    END LOOP;
    RETURN NEXT;
END $$;
REVOKE ALL ON FUNCTION lake_replication.measure_native_snapshot(text,bigint,bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.measure_native_snapshot(text,bigint,bigint)
    TO lake_replication_admin;

-- Catalog-only descriptor shared with keeper admission. This grants no
-- controller, staging, verification or activation privileges.
GRANT EXECUTE ON FUNCTION lake_replication.native_snapshot_source_definition(oid)
    TO lake_replication_admin;

CREATE FUNCTION lake_replication.measure_native_keeper_input(
    p_publication text, p_max_rows bigint DEFAULT 250000, p_max_bytes bigint DEFAULT 134217728
) RETURNS TABLE (table_count integer, measured_rows bigint, measured_input_bytes bigint,
                 input_status text, blocking_source oid)
LANGUAGE plpgsql STABLE SECURITY INVOKER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    source record;
    row_bytes bigint;
    start_rows bigint;
    tables oid[] := lake_replication.native_snapshot_source_tables(p_publication);
BEGIN
    IF p_max_rows IS NULL OR p_max_rows NOT BETWEEN 1 AND 250000
       OR p_max_bytes IS NULL OR p_max_bytes NOT BETWEEN 2 AND 134217728 THEN
        RAISE EXCEPTION 'invalid native snapshot staging limits' USING ERRCODE='22023';
    END IF;
    table_count := cardinality(tables);
    measured_rows := 0;
    measured_input_bytes := 0;
    -- Inspect the whole set before reading any source. Include the ordinary
    -- writer's schema restrictions and duplicate target name checks.
    SELECT i.source_oid INTO blocking_source
    FROM lake_replication.inspect_native_snapshot_schema(p_publication) i
    WHERE cardinality(i.table_issues)>0 OR i.column_issues<>'{}'::jsonb
       OR NOT EXISTS (SELECT FROM lake_replication.native_snapshot_source_definition(i.source_oid))
    ORDER BY i.source_oid LIMIT 1;
    IF FOUND THEN
        input_status := 'unsupported_schema';
        RETURN NEXT;
        RETURN;
    END IF;
    FOR source IN SELECT c.oid,c.relname,n.nspname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                  WHERE c.oid=ANY(tables) ORDER BY c.oid LOOP
        blocking_source := source.oid;
        start_rows := measured_rows;
        -- JSONB arrays have two bracket bytes and a two-byte separator
        -- between rows. Every nonempty page thus costs two bytes per row
        -- beyond the encoded objects, regardless of where pages break.
        FOR row_bytes IN EXECUTE format(
            'SELECT octet_length(to_jsonb(t.*)::text)::bigint+2 FROM ONLY %I.%I t LIMIT $1',
            source.nspname,source.relname) USING p_max_rows-measured_rows+1 LOOP
            measured_rows := measured_rows+1;
            measured_input_bytes := measured_input_bytes+row_bytes;
            IF row_bytes>1048576 OR measured_rows>p_max_rows OR measured_input_bytes>p_max_bytes THEN
                input_status := CASE WHEN row_bytes>1048576 THEN 'page_limit'
                                     WHEN measured_rows>p_max_rows THEN 'row_limit' ELSE 'byte_limit' END;
                RETURN NEXT;
                RETURN;
            END IF;
        END LOOP;
        IF start_rows=measured_rows THEN
            measured_input_bytes := measured_input_bytes+2;
            IF measured_input_bytes>p_max_bytes THEN
                input_status := 'byte_limit';
                RETURN NEXT;
                RETURN;
            END IF;
        END IF;
    END LOOP;
    input_status := 'within_limits';
    blocking_source := NULL;
    RETURN NEXT;
END $$;
REVOKE ALL ON FUNCTION lake_replication.measure_native_keeper_input(text,bigint,bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.measure_native_keeper_input(text,bigint,bigint)
    TO lake_replication_admin;
