-- These names carry privileges in every database with the extension. Check
-- cluster role state before the packaged installation can commit any grants.
DO $shared_roles$
DECLARE
    role_name name;
    shared_role record;
BEGIN
    FOREACH role_name IN ARRAY ARRAY['lake_replication_admin', 'lake_replication_worker',
                                     'lake_replication_native_operator']::name[]
    LOOP
        SELECT role.rolcanlogin OR role.rolsuper OR role.rolcreaterole OR role.rolcreatedb
                   OR role.rolreplication OR role.rolbypassrls AS unsafe_attributes,
               EXISTS (
                   SELECT FROM pg_catalog.pg_auth_members WHERE member = role.oid
               ) AS has_parent,
               -- A non-superuser with CREATEROLE gets ADMIN OPTION on a newly
               -- created role, recorded as a grant from the bootstrap superuser.
               -- Validate delegation through intermediary group roles too.
               EXISTS (
                   WITH RECURSIVE reachable_roles(oid) AS (
                       SELECT role.oid
                       UNION
                       SELECT membership.member FROM reachable_roles AS reachable
                       JOIN pg_catalog.pg_auth_members AS membership
                         ON membership.roleid = reachable.oid
                   )
                   SELECT FROM reachable_roles AS reachable
                   JOIN pg_catalog.pg_auth_members AS membership ON membership.roleid = reachable.oid
                   JOIN pg_catalog.pg_roles AS grantor ON grantor.oid = membership.grantor
                   JOIN pg_catalog.pg_roles AS grantee ON grantee.oid = membership.member
                   WHERE NOT grantor.rolsuper OR (membership.admin_option AND NOT grantee.rolsuper)
               ) AS unsafe_membership
        INTO shared_role
        FROM pg_catalog.pg_roles AS role
        WHERE role.rolname = role_name;

        IF NOT FOUND THEN
            -- A concurrent CREATE ROLE with this name must abort installation.
            EXECUTE pg_catalog.format('CREATE ROLE %I NOLOGIN', role_name);
            CONTINUE;
        END IF;

        IF shared_role.unsafe_attributes THEN
            RAISE EXCEPTION 'unsafe attributes on shared role %', role_name
                USING ERRCODE = '42501';
        END IF;

        IF shared_role.has_parent THEN
            RAISE EXCEPTION 'shared role % must not belong to another role', role_name
                USING ERRCODE = '42501';
        END IF;

        IF shared_role.unsafe_membership THEN
            RAISE EXCEPTION 'unsafe membership grant on shared role %', role_name
                USING ERRCODE = '42501';
        END IF;
    END LOOP;
END
$shared_roles$ LANGUAGE plpgsql;
