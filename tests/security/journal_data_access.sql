\set ON_ERROR_STOP on
-- Run as the installer in a private database with an installed extension.
-- worker_login must already have the packaged WORKER_GRANTS.sql privileges.
BEGIN;

CREATE ROLE journal_data_ordinary LOGIN;
CREATE ROLE journal_data_credentials LOGIN IN ROLE lake_replication_worker;
CREATE ROLE journal_data_operator LOGIN IN ROLE lake_replication_admin;
CREATE ROLE journal_data_reader LOGIN IN ROLE pg_read_all_data;

-- Give the ordinary login schema visibility for this test so relation and
-- helper denials exercise object ACLs independently of the schema ACL.
GRANT USAGE ON SCHEMA lake_replication TO journal_data_ordinary;
SET LOCAL search_path = pg_catalog, lake_replication, public, pg_temp;

CREATE TABLE public.journal_data_fixture_target(value text);
SELECT create_subscription(42, 1, 1, 'journal_acl_first', 'journal_acl_first', ARRAY['fixture']) AS first_id \gset
SELECT create_subscription(42, 1, 1, 'journal_acl_second', 'journal_acl_second', ARRAY['fixture']) AS second_id \gset

INSERT INTO worker_launch_config (
    subscription_id, slot_name, publication_name, source_database, destination_database,
    source_address, destination_address, destination_schema, desired_state, journal_worker_oid
)
VALUES
    (:first_id, 'journal_acl_first', 'fixture', 'fixture', current_database(),
     '127.0.0.1:5432', '127.0.0.1:5432', 'public', 'stopped', :'worker_login'::regrole::oid),
    (:second_id, 'journal_acl_second', 'fixture', 'fixture', current_database(),
     '127.0.0.1:5432', '127.0.0.1:5432', 'public', 'stopped', 'journal_data_credentials'::regrole::oid);
UPDATE worker_launch_config
SET origin_system_identifier = (SELECT system_identifier FROM pg_control_system()),
    origin_database_oid = (SELECT oid FROM pg_database WHERE datname = current_database())
WHERE subscription_id IN (:first_id, :second_id);
INSERT INTO source_connections (subscription_id, conninfo, source_user)
VALUES (:first_id, 'host=127.0.0.1 user=first_fixture', 'first_fixture'),
       (:second_id, 'host=127.0.0.1 user=second_fixture', 'second_fixture');

INSERT INTO relations (subscription_id, remote_relation_id, schema_version, source_namespace,
                       source_relation, replica_identity, columns)
SELECT id, 42, 1, 'public', 'fixture', 'd', '[{"name":"value"}]'
FROM (VALUES (:first_id), (:second_id)) AS fixture(id);

INSERT INTO initial_copies (subscription_id, remote_relation_id, relation_schema_version,
                            destination_relation, consistent_lsn, snapshot_name, state, overwrite_destination)
SELECT id, 42, 1, 'public.journal_data_fixture_target', '0/8', 'fixture', 'copying', false
FROM (VALUES (:first_id), (:second_id)) AS fixture(id);

INSERT INTO initial_copy_rows
VALUES (:first_id, 42, 1, 0, '{"value":"first legacy"}'),
       (:second_id, 42, 1, 0, '{"value":"second legacy"}');
SELECT append_initial_copy_rows(:first_id, 42, 1, 1, '[{"value":"first chunk"}]');
SELECT append_initial_copy_rows(:second_id, 42, 1, 1, '[{"value":"second chunk"}]');

SELECT stage_transaction(:first_id, 1, '0/8', '0/8', '0/8', '2026-01-01',
    '[{"operation":"insert","remote_relation_id":42,"relation_schema_version":1,"new_tuple":{"value":"first journal"}}]');
SELECT stage_transaction(:second_id, 1, '0/8', '0/8', '0/8', '2026-01-01',
    '[{"operation":"insert","remote_relation_id":42,"relation_schema_version":1,"new_tuple":{"value":"second journal"}}]');
SELECT begin_stream(:first_id, 2, '0/10');
SELECT begin_stream(:second_id, 2, '0/10');
SELECT append_stream_segment(:first_id, 2, '[{"value":"first stream"}]');
SELECT append_stream_segment(:second_id, 2, '[{"value":"second stream"}]');
INSERT INTO journal_limits(subscription_id) VALUES (:first_id), (:second_id);

-- These functions run with the caller's permissions and roll back with the fixture.
CREATE FUNCTION public.journal_data_expect_denied(statement text) RETURNS void
LANGUAGE plpgsql SECURITY INVOKER AS $$
BEGIN
    EXECUTE statement;
    RAISE EXCEPTION '% unexpectedly executed %', current_user, statement;
EXCEPTION WHEN insufficient_privilege THEN
    RETURN;
END
$$;

CREATE FUNCTION public.journal_data_check(first_id bigint, second_id bigint,
                                         can_read boolean, can_read_legacy boolean)
RETURNS void LANGUAGE plpgsql SECURITY INVOKER AS $$
DECLARE
    query record;
    actual text[];
    filter text := format(' WHERE subscription_id IN (%s,%s)', first_id, second_id);
BEGIN
    FOR query IN SELECT * FROM (VALUES
        ('transactions', 'payload->0->''new_tuple''->>''value''', 'journal', can_read),
        ('changes JOIN transactions USING (transaction_id)', 'new_tuple->>''value''', 'journal', can_read),
        ('streamed_transactions', 'xid::text', 'xid', can_read),
        ('streamed_changes', 'change->>''value''', 'stream', can_read),
        ('initial_copies', 'state', 'state', can_read),
        ('initial_copy_legacy_rows', 'row_data->>''value''', 'legacy', can_read_legacy),
        ('initial_copy_chunks', 'rows->0->>''value''', 'chunk', can_read),
        ('initial_copy_rows', 'row_data->>''value''', 'both stores', can_read)
    ) AS checks(source, value, payload, allowed)
    LOOP
        IF NOT query.allowed THEN
            PERFORM public.journal_data_expect_denied(format('SELECT %s FROM %s%s', query.value, query.source, filter));
            CONTINUE;
        END IF;
        EXECUTE format('SELECT array_agg(value ORDER BY value) FROM (SELECT %s AS value FROM %s%s) AS rows',
                       query.value, query.source, filter) INTO actual;
        IF actual IS DISTINCT FROM (CASE query.payload
            WHEN 'xid' THEN ARRAY['2', '2']
            WHEN 'state' THEN ARRAY['copying', 'copying']
            WHEN 'both stores' THEN ARRAY['first chunk', 'first legacy', 'second chunk', 'second legacy']
            ELSE ARRAY['first ' || query.payload, 'second ' || query.payload]
        END) THEN
            RAISE EXCEPTION '% read unexpected values from %: %', current_user, query.source, actual;
        END IF;
    END LOOP;
END
$$;

SELECT public.journal_data_check(:first_id, :second_id, true, true);

SET SESSION AUTHORIZATION journal_data_ordinary;
SELECT public.journal_data_check(:first_id, :second_id, false, false);
SELECT public.journal_data_expect_denied('SELECT * FROM journal_admission');
SELECT public.journal_data_expect_denied('SELECT * FROM subscription_status');
SELECT public.journal_data_expect_denied('SELECT * FROM metrics');
SELECT public.journal_data_expect_denied('SELECT admit_initial_copy()');
SELECT public.journal_data_expect_denied('SELECT route_staging_row()');
SELECT public.journal_data_expect_denied('SELECT guard_staging_store()');
SELECT public.journal_data_expect_denied(format('SELECT abort_stream(%s, 2)', :second_id));
SELECT public.journal_data_expect_denied(format('SELECT append_initial_copy_rows(%s, 42, 1, 2, ''[{}]'')', :second_id));
SELECT public.journal_data_expect_denied('DELETE FROM initial_copy_rows');
RESET SESSION AUTHORIZATION;

SET SESSION AUTHORIZATION journal_data_credentials;
SELECT public.journal_data_check(:first_id, :second_id, false, false);
SELECT public.journal_data_expect_denied('SELECT * FROM journal_admission');
RESET SESSION AUTHORIZATION;

SET SESSION AUTHORIZATION journal_data_operator;
SELECT public.journal_data_check(:first_id, :second_id, false, false);
SELECT public.journal_data_expect_denied(format(
    'SELECT try_stage_transaction(%s, 3, ''0/10'', ''0/18'', ''0/18'', ''2026-01-01'', ''[]'')', :second_id));
SELECT public.journal_data_expect_denied(format(
    'SELECT try_commit_stream(%s, 2, ''0/18'', ''0/18'', ''2026-01-01'')', :second_id));
SELECT public.journal_data_expect_denied(format('SELECT append_initial_copy_rows(%s, 42, 1, 2, ''[{}]'')', :second_id));
SELECT count(*) = 2 AND bool_and(pending_transactions = 1) AS has_admission_metadata
FROM journal_admission WHERE subscription_id IN (:first_id, :second_id) \gset
\if :has_admission_metadata
\else
    DO $$ BEGIN RAISE EXCEPTION 'replication operator cannot read journal admission counters'; END $$;
\endif
RESET SESSION AUTHORIZATION;

SET SESSION AUTHORIZATION journal_data_reader;
SELECT public.journal_data_check(:first_id, :second_id, true, true);
SELECT count(*) = 0 AS credentials_hidden
FROM source_connections WHERE subscription_id IN (:first_id, :second_id) \gset
\if :credentials_hidden
\else
    DO $$ BEGIN RAISE EXCEPTION 'pg_read_all_data exposed source credentials'; END $$;
\endif
SELECT public.journal_data_expect_denied('DELETE FROM transactions');
SELECT public.journal_data_expect_denied('DELETE FROM initial_copy_rows');
SELECT public.journal_data_expect_denied(format('SELECT abort_stream(%s, 2)', :second_id));
SELECT public.journal_data_expect_denied('SELECT admit_initial_copy()');
RESET SESSION AUTHORIZATION;

SET SESSION AUTHORIZATION :"worker_login";
SELECT public.journal_data_check(:first_id, :second_id, true, false);
SELECT source_user = 'first_fixture' AS assigned_credential_visible FROM source_credentials(:first_id) \gset
\if :assigned_credential_visible
\else
    DO $$ BEGIN RAISE EXCEPTION 'runtime worker cannot read its assigned source credential'; END $$;
\endif
SELECT public.journal_data_expect_denied(format('SELECT * FROM source_credentials(%s)', :second_id));
SELECT public.journal_data_expect_denied('SELECT * FROM journal_admission');
SELECT public.journal_data_expect_denied('SELECT route_staging_row()');
SELECT public.journal_data_expect_denied('SELECT guard_staging_store()');
SELECT append_initial_copy_rows(:second_id, 42, 1, 2, '[{"value":"worker chunk"}]');
UPDATE initial_copy_rows SET row_data = '{"value":"worker legacy"}'
WHERE subscription_id = :second_id AND row_ordinal = 0;
SELECT append_stream_segment(:second_id, 2, '[{"value":"worker stream"}]');
SELECT try_stage_transaction(:second_id, 3, '0/10', '0/18', '0/18', '2026-01-01',
    '[{"operation":"insert","remote_relation_id":42,"relation_schema_version":1,"new_tuple":{"value":"worker journal"}}]');
SELECT (
    (SELECT count(*) FROM initial_copy_rows WHERE subscription_id = :second_id
         AND row_data->>'value' IN ('worker chunk','worker legacy')) = 2
    AND (SELECT count(*) FROM streamed_changes WHERE subscription_id = :second_id
         AND change->>'value' = 'worker stream') = 1
    AND (SELECT count(*) FROM changes JOIN transactions USING (transaction_id)
         WHERE subscription_id = :second_id AND new_tuple->>'value' = 'worker journal') = 1
) AS worker_can_write \gset
\if :worker_can_write
\else
    DO $$ BEGIN RAISE EXCEPTION 'runtime recipe cannot stage journal and copy payloads'; END $$;
\endif
RESET SESSION AUTHORIZATION;
ROLLBACK;
