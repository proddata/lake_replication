-- Run with psql -X -v max_reader_seconds=... in the maintenance session.
-- This checks the current session only. Supply the maximum lifetime of a
-- reader transaction, including idle time and a safety margin.
\set ON_ERROR_STOP on
-- Load pg_lake before reading its custom setting in a fresh backend.
SELECT lake_iceberg.table_size('pg_catalog.pg_class'::regclass) AS reader_probe_size
\gset
WITH policy AS (
    SELECT pg_catalog.current_setting('pg_lake_engine.orphaned_file_retention_period') AS retention,
           :'max_reader_seconds'::bigint AS required
)
SELECT required AS reader_budget_seconds,
       extract(epoch FROM retention::interval)::bigint AS reader_retention_seconds,
       required > 0 AND extract(epoch FROM retention::interval) > required AS reader_retention_ok
FROM policy
\gset
\echo Orphan retention in seconds :reader_retention_seconds / reader budget :reader_budget_seconds
\if :reader_retention_ok
\echo Reader retention check passed
\else
DO $$ BEGIN
    RAISE EXCEPTION 'orphan retention must exceed a positive reader transaction budget'
        USING ERRCODE = '22023';
END $$;
\endif
