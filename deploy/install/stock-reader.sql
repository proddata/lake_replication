-- Run in a fresh psql -X connection. Default mode verifies the actual reader.
-- Configure only an existing dedicated login with access to the named mirror.
\set ON_ERROR_STOP on
\if :{?configure}
\else
  \set configure off
\endif
BEGIN;
SET LOCAL search_path = pg_catalog, pg_temp;

SELECT current_database() AS reader_database,
       (:'timeout_seconds'::integer BETWEEN 1 AND 2147483) AS valid_timeout,
       EXISTS (
           SELECT FROM pg_roles r
           JOIN pg_class c ON c.relname::text=:'mirror_table'
           JOIN pg_namespace n ON n.oid=c.relnamespace AND n.nspname::text=:'mirror_schema'
           JOIN pg_foreign_table ft ON ft.ftrelid=c.oid
           JOIN pg_foreign_server s ON s.oid=ft.ftserver AND s.srvname='pg_lake_iceberg'
           WHERE r.rolname::text=:'reader_login' AND r.rolcanlogin
             AND NOT (r.rolsuper OR r.rolreplication OR r.rolcreaterole OR r.rolcreatedb OR r.rolbypassrls)
             AND has_schema_privilege(r.oid,n.oid,'USAGE')
             AND has_table_privilege(r.oid,c.oid,'SELECT')
             AND NOT has_table_privilege(r.oid,c.oid,'INSERT,UPDATE,DELETE,TRUNCATE')
             AND NOT has_any_column_privilege(r.oid,c.oid,'INSERT,UPDATE')
       ) AS reader_allowed
\gset
\if :valid_timeout
\else
  DO $$ BEGIN RAISE EXCEPTION 'timeout_seconds must be between 1 and 2147483'; END $$;
\endif
\if :reader_allowed
\else
  DO $$ BEGIN RAISE EXCEPTION 'expected a restricted reader login with SELECT and no writes on the named Iceberg mirror'; END $$;
\endif

\if :configure
  SELECT (:'timeout_seconds'::integer::text || 's') AS reader_timeout
  \gset
  ALTER ROLE :"reader_login" IN DATABASE :"reader_database" SET default_transaction_isolation='repeatable read';
  ALTER ROLE :"reader_login" IN DATABASE :"reader_database" SET default_transaction_read_only=on;
  ALTER ROLE :"reader_login" IN DATABASE :"reader_database" SET transaction_timeout=:'reader_timeout';
\else
  SELECT session_user::text=:'reader_login' AND current_user=session_user
         AND current_setting('transaction_isolation')='repeatable read'
         AND current_setting('transaction_read_only')='on'
         AND (SELECT setting::bigint FROM pg_settings WHERE name='transaction_timeout')
             = :'timeout_seconds'::bigint * 1000 AS reader_ready
  \gset
  \if :reader_ready
    -- Exercise the actual scan without returning any application data.
    SELECT EXISTS (SELECT 1 FROM :"mirror_schema".:"mirror_table") AS reader_scan
    \gset
  \else
    DO $$ BEGIN RAISE EXCEPTION 'connect directly as the reader with the configured isolation, read-only and timeout settings'; END $$;
  \endif
\endif
COMMIT;
\if :configure
  \echo Reader defaults configured. Reconnect as the reader and run without configure.
\else
  \echo Stock reader verification passed.
\endif
