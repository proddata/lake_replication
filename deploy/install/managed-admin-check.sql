\set ON_ERROR_STOP on
\if :{?worker_login}
\else
  \set worker_login ''
\endif
\if :{?source_login}
\else
  \set source_login ''
\endif
\if :{?publication}
\else
  \set publication ''
\endif
\if :{?destination_schema}
\else
  \set destination_schema ''
\endif

\if :{?required_slots}
\else
  \set required_slots ''
\endif
\if :{?required_senders}
\else
  \set required_senders ''
\endif

-- Run with psql -X as the prospective administrator in the application database.
-- Inputs are object names and optional positive capacity requirements. Keep credentials out of psql variables and this report.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL search_path = pg_catalog, pg_temp;

WITH inputs AS (
    SELECT NULLIF(:'worker_login', '') AS worker_name,
           NULLIF(:'source_login', '') AS source_name,
           NULLIF(:'publication', '') AS publication_name,
           NULLIF(:'destination_schema', '') AS target_name
), capacity AS (
    SELECT current_setting('max_replication_slots')::int - (SELECT count(*) FROM pg_replication_slots) AS free_slots,
           current_setting('max_wal_senders')::int - (SELECT count(*) FROM pg_stat_replication) AS free_senders,
           NULLIF(:'required_slots', '')::int AS slots,
           NULLIF(:'required_senders', '')::int AS senders
), db AS (
    SELECT oid FROM pg_database WHERE datname = current_database()
), administrator AS (
    SELECT r.* FROM pg_roles r WHERE r.rolname = session_user
), worker AS (
    SELECT r.* FROM pg_roles r, inputs i WHERE r.rolname::text = i.worker_name
), source AS (
    SELECT r.* FROM pg_roles r, inputs i WHERE r.rolname::text = i.source_name
), publication AS (
    SELECT p.* FROM pg_publication p, inputs i WHERE p.pubname::text = i.publication_name
), source_tables AS (
    SELECT c.* FROM publication p
    JOIN pg_publication_rel pr ON pr.prpubid = p.oid
    JOIN pg_class c ON c.oid = pr.prrelid
), target AS (
    SELECT n.* FROM pg_namespace n, inputs i WHERE n.nspname::text = i.target_name
), required_api(signature) AS (
    VALUES ('lake_replication.set_native_worker_credentials(name,text)'),
           ('lake_replication.set_native_source_credentials(name,name,text)'),
           ('lake_replication.clear_native_worker_credentials(name)'),
           ('lake_replication.local_source_login(name)'),
           ('lake_replication.register_delegated_native(name,name,name,name,name,name,text,text,numeric,oid,bigint,text)'),
           ('lake_replication.store_delegated_native_source(bigint,text,text,text)'),
           ('lake_replication.admin_subscription_id(name)'),
           ('lake_replication.manage_delegated_native(bigint)')
), api AS (
    SELECT r.signature, p.oid
    FROM required_api r
    LEFT JOIN pg_extension e ON e.extname = 'lake_replication'
    LEFT JOIN pg_depend d ON d.refobjid = e.oid AND d.refclassid = 'pg_extension'::regclass
                        AND d.deptype = 'e' AND d.classid = 'pg_proc'::regclass
                        AND d.objid = CASE WHEN EXISTS (
                            SELECT FROM pg_namespace n WHERE n.nspname='lake_replication'
                              AND has_schema_privilege(n.oid, 'USAGE')
                        ) THEN to_regprocedure(r.signature) END
    LEFT JOIN pg_proc p ON p.oid = d.objid
), dblink AS (
    -- Resolve the exact installed extension member used by source discovery.
    SELECT p.oid, p.pronamespace
    FROM pg_extension e
    JOIN pg_depend d ON d.refobjid = e.oid AND d.refclassid = 'pg_extension'::regclass
                    AND d.deptype = 'e' AND d.classid = 'pg_proc'::regclass
    JOIN pg_proc p ON p.oid = d.objid AND p.pronamespace = e.extnamespace
    WHERE e.extname = 'dblink' AND p.proname = 'dblink' AND p.pronargs = 2
      AND p.proargtypes[0] = 'text'::regtype AND p.proargtypes[1] = 'text'::regtype
), checks(position, check_name, passed, action) AS (
    SELECT v.*
    FROM inputs i CROSS JOIN db CROSS JOIN administrator a CROSS JOIN capacity c
    CROSS JOIN LATERAL (VALUES
        (1, 'postgresql_version', current_setting('server_version_num')::int / 10000 = 18,
           'Use the PostgreSQL 18 application database with the provider-installed package.'),
        (2, 'writable_primary', NOT pg_is_in_recovery() AND NOT current_setting('default_transaction_read_only')::boolean,
           'Connect to the writable primary and use a session whose default is read/write.'),
        (3, 'logical_replication', current_setting('wal_level') = 'logical'
           AND current_setting('max_wal_senders')::int > 0 AND current_setting('max_replication_slots')::int > 0,
           'Ask the provider to enable logical WAL and allocate replication senders and slots.'),
        -- PostgreSQL hides shared_preload_libraries from ordinary logins.
        -- The installed module defines this typed, postmaster-only setting.
        (4, 'pg_extension_base_preload', EXISTS (
              SELECT FROM pg_settings s WHERE s.name = 'pg_extension_base.enable_base_worker_launcher'
                AND s.vartype = 'bool' AND s.context = 'postmaster' AND s.setting = 'on'),
           'Have the provider preload pg_extension_base, enable its base worker launcher and restart the server.'),
        (5, 'database_extensions', NOT EXISTS (
              SELECT FROM unnest(ARRAY['lake_replication','pg_lake','pg_lake_table','pg_extension_base','dblink','btree_gist']) AS required(extname)
              WHERE NOT EXISTS (SELECT FROM pg_extension e WHERE e.extname::text = required.extname)),
           'Have the provider install lake_replication and its pg_lake, pg_lake_table, pg_extension_base, dblink and btree_gist prerequisites in this database.'),
        (6, 'direct_admin_login', session_user = current_user AND a.rolcanlogin AND NOT a.rolsuper,
           'Reconnect directly as the intended non-superuser administrator without SET ROLE.'),
        (7, 'effective_admin_role', EXISTS (
              SELECT FROM pg_roles r WHERE r.rolname = 'lake_replication_admin' AND pg_has_role(a.oid, r.oid, 'USAGE')),
           'Have the provider grant inheritable lake_replication_admin privileges to the administrator.'),
        (8, 'database_create', has_database_privilege(a.oid, db.oid, 'CREATE'),
           'Have the database owner grant CREATE for the administrator to prepare application and mirror schemas.'),
        (9, 'managed_admin_api', NOT EXISTS (
              SELECT FROM api WHERE oid IS NULL OR NOT has_function_privilege(a.oid, oid, 'EXECUTE'))
           AND EXISTS (SELECT FROM pg_namespace n WHERE n.nspname = 'lake_replication'
                       AND has_schema_privilege(a.oid, n.oid, 'USAGE')),
           'Have the provider verify the installed SQL-managed native API and its schema USAGE and function EXECUTE grants.'),
        (10, 'source_discovery_dblink', EXISTS (
              SELECT FROM dblink d WHERE has_schema_privilege(a.oid, d.pronamespace, 'USAGE')
                AND has_function_privilege(a.oid, d.oid, 'EXECUTE')),
           'Have the provider grant USAGE on the installed dblink schema and EXECUTE on its dblink(text,text) function.'),
        (11, 'worker_role', CASE WHEN i.worker_name IS NULL THEN a.rolcreaterole ELSE EXISTS (
              SELECT FROM worker w WHERE w.oid <> a.oid AND w.rolcanlogin
                AND NOT (w.rolsuper OR w.rolreplication OR w.rolcreaterole OR w.rolcreatedb OR w.rolbypassrls)
                AND NOT EXISTS (SELECT FROM pg_auth_members m WHERE m.member = w.oid)
                AND EXISTS (SELECT FROM pg_auth_members m WHERE m.roleid = w.oid AND m.member = a.oid AND m.admin_option)
                AND has_database_privilege(w.oid, db.oid, 'CONNECT')) END,
           CASE WHEN i.worker_name IS NULL THEN
             'Have the provider grant CREATEROLE or pass -v worker_login=existing_login for a dedicated worker with direct ADMIN OPTION.'
           ELSE
             'Use a dedicated unprivileged worker LOGIN with CONNECT, no role memberships and direct ADMIN OPTION for this administrator.' END),
        (12, 'source_role', CASE WHEN i.source_name IS NOT NULL THEN EXISTS (
              SELECT FROM source s WHERE s.oid <> a.oid AND s.rolcanlogin AND s.rolreplication AND NOT s.rolsuper
                AND has_database_privilege(s.oid, db.oid, 'CONNECT')) END,
           CASE WHEN i.source_name IS NULL THEN 'Supply the provider-provisioned source name with -v source_login=existing_login.'
           ELSE 'Have the provider supply a separate non-superuser REPLICATION LOGIN with CONNECT.' END),
        (13, 'source_control_functions', CASE WHEN EXISTS (SELECT FROM source) THEN EXISTS (
              SELECT FROM source s WHERE has_function_privilege(s.oid, 'pg_catalog.pg_control_system()', 'EXECUTE')
                AND has_function_privilege(s.oid, 'pg_catalog.pg_control_checkpoint()', 'EXECUTE')) END,
           'Have the provider grant the source login EXECUTE on pg_catalog.pg_control_system() and pg_catalog.pg_control_checkpoint().'),
        (14, 'prepared_object_inputs', CASE WHEN i.publication_name IS NOT NULL OR i.target_name IS NOT NULL
              THEN i.publication_name IS NOT NULL AND i.target_name IS NOT NULL END,
           'Pass both -v publication=existing_publication and -v destination_schema=existing_schema to check prepared objects.'),
        (15, 'publication', CASE WHEN i.publication_name IS NOT NULL THEN EXISTS (
              SELECT FROM publication p WHERE pg_has_role(a.oid, p.pubowner, 'USAGE')
                AND NOT p.puballtables AND NOT p.pubviaroot AND p.pubinsert AND p.pubupdate AND p.pubdelete AND p.pubtruncate
                AND NOT EXISTS (SELECT FROM pg_publication_namespace pn WHERE pn.pnpubid = p.oid)
                AND NOT EXISTS (SELECT FROM pg_publication_rel pr WHERE pr.prpubid = p.oid
                                AND (pr.prqual IS NOT NULL OR pr.prattrs IS NOT NULL))
                AND (SELECT count(*) FROM source_tables) BETWEEN 1 AND 32) END,
           'Use a publication this administrator owns with 1 to 32 explicit unfiltered tables, all columns and all operations.'),
        (16, 'publication_table_ownership', CASE WHEN EXISTS (SELECT FROM source_tables) THEN NOT EXISTS (
              SELECT FROM source_tables t WHERE NOT pg_has_role(a.oid, t.relowner, 'USAGE')) END,
           'Make the administrator the effective owner of every publication table.'),
        (17, 'source_table_access', CASE WHEN EXISTS (SELECT FROM source) AND EXISTS (SELECT FROM source_tables) THEN NOT EXISTS (
              SELECT FROM source s CROSS JOIN source_tables t WHERE NOT has_schema_privilege(s.oid, t.relnamespace, 'USAGE')
                OR NOT has_table_privilege(s.oid, t.oid, 'SELECT')) END,
           'Grant the source login USAGE on publication schemas and SELECT on each publication table.'),
        (18, 'worker_table_access', CASE WHEN EXISTS (SELECT FROM worker) AND EXISTS (SELECT FROM source_tables) THEN NOT EXISTS (
              SELECT FROM worker w CROSS JOIN source_tables t WHERE NOT has_schema_privilege(w.oid, t.relnamespace, 'USAGE')
                OR NOT has_table_privilege(w.oid, t.oid, 'SELECT')) END,
           'Grant the worker login USAGE on publication schemas and SELECT on each publication table.'),
        (19, 'destination_schema', CASE WHEN i.target_name IS NOT NULL THEN EXISTS (
              SELECT FROM target n WHERE pg_has_role(a.oid, n.nspowner, 'USAGE')
                AND n.nspname NOT IN ('public', 'information_schema', 'lake_replication')
                AND n.nspname::text !~ '^pg_'
                AND NOT EXISTS (SELECT FROM pg_class c WHERE c.relnamespace = n.oid)) END,
           'Create a dedicated empty mirror schema owned by the administrator.'),
        (20, 'lake_replication_hook', EXISTS (
              SELECT FROM pg_settings s WHERE s.name = 'lake_replication.launcher_naptime_ms'
                AND s.vartype = 'integer' AND s.context = 'sighup'),
           'Have the provider load the lake_replication library for fresh administrator connections.'),
        (21, 'slot_capacity', c.slots > 0 AND c.slots <= c.free_slots,
           format('Observed %s free replication slots. Supply a positive required_slots count and include temporary exporters. Ask the provider for capacity if needed.', c.free_slots)),
        (22, 'sender_capacity', c.senders > 0 AND c.senders <= c.free_senders,
           format('Observed %s free WAL senders. Supply a positive required_senders count and include concurrent replication connections.', c.free_senders)),
        (23, 'provider_runtime', NULL::boolean,
           'Ask the provider to verify IPv4 loopback SCRAM, worker execution, pg_lake runtime, pgduck and object storage. Confirm with a disposable native lifecycle test.')
    ) AS v(position, check_name, passed, action)
), findings AS (
    SELECT position, check_name,
           CASE WHEN passed THEN 'pass' WHEN passed IS FALSE THEN 'fail' ELSE 'unverified' END AS status,
           CASE WHEN passed THEN '' ELSE action END AS action
    FROM checks
    UNION ALL
    SELECT 24, 'slot_wal_retention', 'warning',
           'max_slot_wal_keep_size=-1 allows unlimited WAL retention by slots. Monitor retained WAL and free disk space. Confirm disk protection and outage response with the provider.'
    WHERE current_setting('max_slot_wal_keep_size') = '-1'
)
SELECT jsonb_agg(jsonb_build_object('check_name', check_name, 'status', status, 'action', action)
                 ORDER BY position) AS report,
       bool_or(status = 'fail') AS failed
FROM findings \gset managed_admin_

SELECT item->>'check_name' AS "check", item->>'status' AS status, item->>'action' AS action
FROM jsonb_array_elements(:'managed_admin_report'::jsonb) WITH ORDINALITY AS report(item, position)
ORDER BY position;

\if :managed_admin_failed
  DO $$ BEGIN RAISE EXCEPTION 'managed administrator prerequisites failed; see failed checks above'; END $$;
\endif
ROLLBACK;
