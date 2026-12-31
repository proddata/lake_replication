-- PostgreSQL may run a trusted extension script as the bootstrap superuser.
-- Authorize the recorded installer before migrations or cluster-wide grants.
-- Never resolve installation objects through a caller-selected schema.
SET LOCAL search_path = pg_catalog, pg_temp;
-- The journal and control tables are ordinary PostgreSQL heaps. Session
-- defaults supplied by the installer must not select their storage.
SET LOCAL default_table_access_method = heap;
SET LOCAL default_tablespace = '';

DO $install$
DECLARE
    development_update CONSTANT boolean := false;
    installer oid;
    installer_is_superuser boolean;
    creator oid;
    target_schema name;
    dependency_name name;
    privileged_schema name;
BEGIN
    SELECT e.extowner, r.rolsuper, n.nspname
      INTO STRICT installer, installer_is_superuser, target_schema
    FROM pg_catalog.pg_extension e
    JOIN pg_catalog.pg_roles r ON r.oid=e.extowner
    JOIN pg_catalog.pg_namespace n ON n.oid=e.extnamespace
    WHERE e.extname='lake_replication';

    IF NOT installer_is_superuser AND NOT EXISTS (
        SELECT FROM pg_catalog.pg_roles a WHERE a.rolname='lake_replication_admin'
            AND pg_catalog.pg_has_role(installer,a.oid,'USAGE')
    ) THEN
        RAISE EXCEPTION 'installation requires provider-granted lake_replication_admin'
            USING ERRCODE='42501';
    END IF;

    IF NOT installer_is_superuser AND pg_catalog.current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'trusted installation requires READ COMMITTED isolation'
            USING ERRCODE='25001';
    END IF;

    IF target_schema NOT IN ('pg_catalog','public') THEN
        RAISE EXCEPTION 'lake_replication extension must be installed in public or pg_catalog'
            USING ERRCODE='42501';
    END IF;

    SELECT oid INTO STRICT creator FROM pg_catalog.pg_roles
    WHERE rolname = current_user AND rolsuper;

    IF development_update THEN
        -- The development update is provider-only. Never install privileged
        -- functions into an unrelated or customer-writable control schema.
        IF NOT installer_is_superuser OR NOT EXISTS (
            SELECT FROM pg_catalog.pg_namespace n
            JOIN pg_catalog.pg_roles owner ON owner.oid=n.nspowner AND owner.rolsuper
            JOIN pg_catalog.pg_depend d ON d.classid='pg_catalog.pg_namespace'::regclass
                AND d.objid=n.oid AND d.deptype='e'
                AND d.refclassid='pg_catalog.pg_extension'::regclass
            JOIN pg_catalog.pg_extension e ON e.oid=d.refobjid AND e.extname='lake_replication'
            WHERE n.nspname='lake_replication'
              AND NOT EXISTS (
                  SELECT FROM pg_catalog.aclexplode(n.nspacl) a
                  LEFT JOIN pg_catalog.pg_roles g ON g.oid=a.grantee
                  WHERE a.privilege_type='CREATE' AND g.rolsuper IS NOT TRUE
              )
              AND NOT EXISTS (
                  SELECT FROM pg_catalog.pg_default_acl a
                  WHERE a.defaclrole=creator AND a.defaclnamespace=n.oid
              )
        ) THEN
            RAISE EXCEPTION 'development update requires a provider-controlled extension and schema'
                USING ERRCODE='42501';
        END IF;
    ELSIF EXISTS (SELECT FROM pg_catalog.pg_namespace WHERE nspname = 'lake_replication') THEN
        RAISE EXCEPTION 'lake_replication control schema already exists'
            USING ERRCODE='42501';
    END IF;

    -- The package's search path excludes relocatable prerequisite schemas.
    -- Privileged dependencies must have provider owners, and the pinned
    -- pg_lake and pg_extension_base distributions designate pg_catalog.
    SELECT d.name INTO dependency_name
    FROM (VALUES ('pg_lake', true), ('pg_extension_base', true),
                 ('dblink', false), ('btree_gist', false)) AS d(name, in_catalog)
    LEFT JOIN pg_catalog.pg_extension e ON e.extname = d.name
    LEFT JOIN pg_catalog.pg_roles owner ON owner.oid = e.extowner
    WHERE owner.rolsuper IS NOT TRUE
       OR (d.in_catalog AND e.extnamespace <> 'pg_catalog'::pg_catalog.regnamespace)
    LIMIT 1;
    IF FOUND THEN
        RAISE EXCEPTION 'unsafe provider dependency %', dependency_name
            USING ERRCODE='42501';
    END IF;

    -- The launcher registration is schema-qualified. Protect that schema from
    -- unprivileged object creation, including additional function overloads.
    SELECT n.nspname INTO privileged_schema
    FROM pg_catalog.pg_namespace n
    JOIN pg_catalog.pg_roles owner ON owner.oid = n.nspowner
    WHERE n.nspname IN ('pg_catalog', 'extension_base')
      AND (NOT owner.rolsuper OR EXISTS (
          SELECT FROM pg_catalog.aclexplode(
              COALESCE(n.nspacl, pg_catalog.acldefault('n', n.nspowner))) acl
          LEFT JOIN pg_catalog.pg_roles grantee ON grantee.oid = acl.grantee
          WHERE acl.privilege_type = 'CREATE' AND grantee.rolsuper IS NOT TRUE
      ));
    IF FOUND THEN
        RAISE EXCEPTION 'unsafe ownership or CREATE grants on schema %', privileged_schema
            USING ERRCODE='42501';
    END IF;

    IF NOT EXISTS (
        SELECT FROM pg_catalog.pg_proc p
        JOIN pg_catalog.pg_roles owner ON owner.oid = p.proowner
        JOIN pg_catalog.pg_language l ON l.oid = p.prolang
        JOIN pg_catalog.pg_depend member
          ON member.classid = 'pg_catalog.pg_proc'::pg_catalog.regclass
         AND member.objid = p.oid AND member.deptype = 'e'
         AND member.refclassid = 'pg_catalog.pg_extension'::pg_catalog.regclass
        JOIN pg_catalog.pg_extension e ON e.oid = member.refobjid
        JOIN pg_catalog.pg_depend schema_member
          ON schema_member.classid = 'pg_catalog.pg_namespace'::pg_catalog.regclass
         AND schema_member.objid = p.pronamespace AND schema_member.deptype = 'e'
         AND schema_member.refclassid = member.refclassid AND schema_member.refobjid = e.oid
        WHERE p.oid = pg_catalog.to_regprocedure('extension_base.register_worker(text,regproc)')
          AND e.extname = 'pg_extension_base' AND owner.rolsuper AND l.lanname = 'c'
          AND p.prokind = 'f' AND NOT p.proretset
          AND p.prorettype = 'pg_catalog.int8'::pg_catalog.regtype
          AND p.provariadic = 0 AND p.pronargdefaults = 0
          AND NOT EXISTS (
              SELECT FROM pg_catalog.aclexplode(
                  COALESCE(p.proacl, pg_catalog.acldefault('f', p.proowner))) acl
              LEFT JOIN pg_catalog.pg_roles grantee ON grantee.oid = acl.grantee
              WHERE acl.privilege_type = 'EXECUTE' AND grantee.rolsuper IS NOT TRUE
          )
    ) THEN
        RAISE EXCEPTION 'unsafe pg_extension_base worker registration function'
            USING ERRCODE='42501';
    END IF;

    -- Global provider defaults apply to the fresh schema and all objects it
    -- receives. Allow owner grants and PostgreSQL's built-in PUBLIC defaults.
    -- Comparing added rights preserves providers' restrictive defaults.
    IF EXISTS (
        SELECT FROM pg_catalog.pg_default_acl d
        CROSS JOIN LATERAL pg_catalog.aclexplode(d.defaclacl) acl
        WHERE d.defaclrole = creator AND d.defaclnamespace = 0
          AND d.defaclobjtype IN ('n', 'r', 'S', 'f', 'T')
          AND acl.grantee <> creator
          AND NOT EXISTS (
              SELECT FROM pg_catalog.aclexplode(pg_catalog.acldefault(
                  CASE d.defaclobjtype WHEN 'S' THEN 's'::"char" ELSE d.defaclobjtype END,
                  creator)) standard
              WHERE standard.grantee = acl.grantee
                AND standard.privilege_type = acl.privilege_type
                AND standard.is_grantable = acl.is_grantable
          )
    ) THEN
        RAISE EXCEPTION 'unsafe default privileges for lake_replication object owner'
            USING ERRCODE='42501';
    END IF;
END
$install$ LANGUAGE plpgsql;
