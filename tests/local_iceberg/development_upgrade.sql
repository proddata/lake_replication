SET plpgsql.check_asserts = on;
SET statement_timeout = '15s';

CREATE FUNCTION pg_temp.assert_operator_grants() RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    ASSERT has_column_privilege('rehearsal_reader', 'lake_replication.checkpoints', 'published_lsn', 'SELECT WITH GRANT OPTION');
    ASSERT NOT has_column_privilege('rehearsal_reader', 'lake_replication.checkpoints', 'staged_lsn', 'SELECT');
    ASSERT has_column_privilege('rehearsal_reader', 'lake_replication.initial_copy_rows', 'row_data', 'SELECT');
    ASSERT NOT has_column_privilege('rehearsal_reader', 'lake_replication.initial_copy_rows', 'row_ordinal', 'SELECT');
END
$$;

\if :{?verify_restore}
DO $$ BEGIN
    ASSERT NOT has_function_privilege('rehearsal_reader','lake_replication.rebuild_restored_journal_claims()', 'EXECUTE');
    BEGIN
        PERFORM lake_replication.validate_runtime_state();
        RAISE EXCEPTION 'restore accepted missing journal target ownership';
    EXCEPTION WHEN check_violation THEN
        IF SQLERRM NOT LIKE 'journal target ownership%' THEN RAISE; END IF;
    END;
    BEGIN
        INSERT INTO lake_replication.journal_target_ownership
        SELECT 'public.rehearsal_mirror'::regclass,subscription_id,99 FROM lake_replication.subscriptions;
        PERFORM lake_replication.rebuild_restored_journal_claims();
        RAISE EXCEPTION 'claim restore accepted a conflict';
    EXCEPTION WHEN object_not_in_prerequisite_state THEN
        IF SQLERRM NOT LIKE 'invalid or conflicting%' THEN RAISE; END IF;
    END;
    BEGIN
        UPDATE lake_replication.worker_launch_config SET desired_state='running';
        PERFORM lake_replication.rebuild_restored_journal_claims();
        RAISE EXCEPTION 'claim restore accepted an enabled subscription';
    EXCEPTION WHEN object_not_in_prerequisite_state THEN
        IF SQLERRM NOT LIKE 'journal claim restore requires stopped%' THEN RAISE; END IF;
    END;
    ASSERT lake_replication.rebuild_restored_journal_claims() = 1;
    ASSERT lake_replication.rebuild_restored_journal_claims() = 0;
    ASSERT (SELECT target_oid='public.rehearsal_mirror'::regclass AND remote_relation_id=42
            FROM lake_replication.journal_target_ownership);
    ASSERT NOT (SELECT lake_replication.worker_binding_matches(subscription_id)
                FROM lake_replication.worker_launch_config);
END $$;
\echo PASS restored claims use local target identities, reject conflicts and preserve the database fence
SELECT lake_replication.validate_runtime_state();
SELECT pg_temp.assert_operator_grants();
DO $$ BEGIN
    ASSERT (SELECT extversion FROM pg_extension WHERE extname = 'lake_replication') = '0.1.0-beta.5';
    ASSERT (SELECT ROW(received_lsn, staged_lsn, published_lsn, acknowledged_lsn)
            FROM lake_replication.checkpoints)
         = ROW('0/10'::pg_lsn, '0/10'::pg_lsn, '0/8'::pg_lsn, '0/10'::pg_lsn);
    ASSERT (SELECT publication_mode = 'journaled' AND journal_worker_oid IS NULL AND desired_state = 'stopped'
            FROM lake_replication.worker_launch_config);
    ASSERT ARRAY(SELECT ROW(xid, end_lsn, state) FROM lake_replication.transactions ORDER BY xid)
         = ARRAY[ROW(1::bigint, '0/8'::pg_lsn, 'published'::text), ROW(2::bigint, '0/10'::pg_lsn, 'staged'::text)];
    ASSERT (SELECT ROW(remote_relation_id, relation_schema_version, destination_relation,
                       consistent_lsn, snapshot_name, state, overwrite_destination, rows_copied)
            FROM lake_replication.initial_copies)
         = ROW(42::oid, 1::bigint, 'public.rehearsal_mirror'::regclass,
               '0/8'::pg_lsn, 'rehearsal'::text, 'copying'::text, false, 3::bigint);
    ASSERT (SELECT row_ordinal = 0 AND row_data = '{"id":7}' FROM lake_replication.initial_copy_legacy_rows);
    ASSERT (SELECT row_ordinal = 1 AND rows = '[{"id":8},{"id":9}]' FROM lake_replication.initial_copy_chunks);
END $$;
SET ROLE rehearsal_reader;
DO $$ BEGIN
    ASSERT (SELECT published_lsn FROM lake_replication.checkpoints) = '0/8'::pg_lsn;
    ASSERT (SELECT jsonb_agg(row_data ORDER BY row_data) FROM lake_replication.initial_copy_rows)
         = '[{"id":7},{"id":8},{"id":9}]'::jsonb;
END $$;
RESET ROLE;
\echo PASS logical restore retains checkpoint positions, journal state, both initial-copy stores and operator grants
\else
CREATE EXTENSION pg_lake CASCADE;
CREATE EXTENSION dblink;
CREATE EXTENSION lake_replication VERSION '0.1.0-beta.4';
CREATE ROLE rehearsal_reader;
CREATE ROLE rehearsal_provider SUPERUSER;
GRANT USAGE ON SCHEMA lake_replication TO rehearsal_reader;
GRANT SELECT(published_lsn) ON lake_replication.checkpoints TO rehearsal_reader WITH GRANT OPTION;
GRANT SELECT(row_data) ON lake_replication.initial_copy_rows TO rehearsal_reader;

SELECT lake_replication.create_subscription(42, 1, 1, 'rehearsal', 'rehearsal', ARRAY['pub']) AS sub_id \gset
INSERT INTO lake_replication.worker_launch_config
    (subscription_id, slot_name, publication_name, source_database, destination_database,
     source_address, destination_address, destination_schema, desired_state)
VALUES (:sub_id, 'rehearsal', 'pub', current_database(), current_database(),
        '127.0.0.1', '127.0.0.1', 'public', 'stopped');
SELECT lake_replication.stage_transaction(:sub_id, 1, '0/7', '0/7', '0/8', '2026-01-01', '[]');
SELECT lake_replication.finish_batch(lake_replication.prepare_batch(:sub_id, 'first', '0/7', '0/8'));
SELECT lake_replication.stage_transaction(:sub_id, 2, '0/F', '0/F', '0/10', '2026-01-01', '[]');
SELECT lake_replication.mark_acknowledged(:sub_id, '0/10');

CREATE TABLE public.rehearsal_mirror(id bigint);
INSERT INTO lake_replication.relations
    (subscription_id, remote_relation_id, schema_version, source_namespace,
     source_relation, replica_identity, columns, destination_relation)
VALUES (:sub_id, 42, 1, 'public', 'source', 'd', '[]', 'public.rehearsal_mirror');
INSERT INTO lake_replication.initial_copies
    (subscription_id, remote_relation_id, relation_schema_version, destination_relation,
     consistent_lsn, snapshot_name, state, overwrite_destination, rows_copied)
VALUES (:sub_id, 42, 1, 'public.rehearsal_mirror', '0/8', 'rehearsal', 'copying', false, 1);
INSERT INTO lake_replication.initial_copy_rows VALUES (:sub_id, 42, 1, 0, '{"id":7}');

CREATE TEMP TABLE expected_checkpoint AS TABLE lake_replication.checkpoints;
CREATE TEMP TABLE expected_copy AS TABLE lake_replication.initial_copy_rows;
CREATE TEMP TABLE expected_journal AS SELECT transaction_id, end_lsn, state FROM lake_replication.transactions;

CREATE FUNCTION pg_temp.assert_preserved(version text, layout "char") RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    ASSERT (SELECT extversion FROM pg_extension WHERE extname = 'lake_replication') = version;
    ASSERT (SELECT relkind FROM pg_class WHERE oid = 'lake_replication.checkpoints'::regclass) = layout;
    ASSERT (SELECT relkind FROM pg_class WHERE oid = 'lake_replication.initial_copy_rows'::regclass) = layout;
    ASSERT (SELECT to_jsonb(c) FROM lake_replication.checkpoints c) = (SELECT to_jsonb(c) FROM expected_checkpoint c);
    ASSERT (SELECT to_jsonb(c) FROM lake_replication.initial_copy_rows c) = (SELECT to_jsonb(c) FROM expected_copy c);
    ASSERT ARRAY(SELECT ROW(transaction_id, end_lsn, state) FROM lake_replication.transactions ORDER BY transaction_id)
         = ARRAY(SELECT ROW(transaction_id, end_lsn, state) FROM expected_journal ORDER BY transaction_id);
    PERFORM pg_temp.assert_operator_grants();
END
$$;

CREATE FUNCTION pg_temp.expect_refusal(expected_state text, expected_message text) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    ALTER EXTENSION lake_replication UPDATE TO '0.1.0-beta.5';
    RAISE EXCEPTION 'upgrade succeeded unexpectedly';
EXCEPTION WHEN OTHERS THEN
    IF SQLSTATE <> expected_state OR strpos(SQLERRM, expected_message) = 0 THEN
        RAISE;
    END IF;
END
$$;

\if :packaged
BEGIN;
GRANT CREATE ON SCHEMA lake_replication TO rehearsal_reader;
SELECT pg_temp.expect_refusal('42501', 'provider-controlled extension and schema');
ROLLBACK;
BEGIN;
ALTER DEFAULT PRIVILEGES IN SCHEMA lake_replication GRANT SELECT ON TABLES TO rehearsal_reader;
SELECT pg_temp.expect_refusal('42501', 'provider-controlled extension and schema');
ROLLBACK;
SELECT pg_temp.assert_preserved('0.1.0-beta.4', 'r');
\echo PASS packaged update refuses unsafe control schema grants and local defaults
\endif

BEGIN;
UPDATE lake_replication.worker_launch_config SET desired_state = 'running';
SELECT pg_temp.expect_refusal('55000', 'stop subscriptions and restart with the new binaries');
ROLLBACK;
SELECT pg_temp.assert_preserved('0.1.0-beta.4', 'r');
\echo PASS upgrade refuses an enabled subscription

BEGIN;
ALTER TABLE lake_replication.initial_copy_rows OWNER TO rehearsal_reader;
SELECT pg_temp.expect_refusal('55000', 'custom dependencies on lake_replication.initial_copy_rows');
ROLLBACK;
BEGIN;
ALTER EXTENSION lake_replication DROP TABLE lake_replication.initial_copy_rows;
SELECT pg_temp.expect_refusal('55000', 'custom dependencies on lake_replication.initial_copy_rows');
ROLLBACK;
SELECT pg_temp.assert_preserved('0.1.0-beta.4', 'r');
\echo PASS upgrade refuses a changed table owner or missing extension membership

BEGIN;
SET LOCAL ROLE rehearsal_reader;
GRANT SELECT(published_lsn) ON lake_replication.checkpoints TO rehearsal_provider;
RESET ROLE;
SELECT pg_temp.expect_refusal('55000', 'custom dependencies on lake_replication.checkpoints');
ROLLBACK;
SELECT pg_temp.assert_preserved('0.1.0-beta.4', 'r');
\echo PASS upgrade refuses a non-owner grant chain

BEGIN;
SELECT lake_replication.create_subscription(42, 1, 1, 'duplicate', 'duplicate', ARRAY['pub']) AS other_id \gset
INSERT INTO lake_replication.relations
    (subscription_id, remote_relation_id, schema_version, source_namespace,
     source_relation, replica_identity, columns, destination_relation)
VALUES (:other_id, 42, 1, 'public', 'source', 'd', '[]', 'public.rehearsal_mirror');
SELECT pg_temp.expect_refusal('23505', 'journal_target_ownership_pkey');
DO $$ BEGIN
    ASSERT to_regclass('lake_replication.checkpoint_ingress') IS NULL;
    ASSERT to_regclass('lake_replication.initial_copy_chunks') IS NULL;
END $$;
ROLLBACK;
SELECT pg_temp.assert_preserved('0.1.0-beta.4', 'r');
\echo PASS ambiguous journal target refuses the upgrade after the checkpoint migration begins

BEGIN;
ALTER SCHEMA lake_replication OWNER TO rehearsal_provider;
ALTER TABLE lake_replication.checkpoints OWNER TO rehearsal_provider;
ALTER TABLE lake_replication.initial_copy_rows OWNER TO rehearsal_provider;
SET LOCAL ROLE rehearsal_provider;
ALTER EXTENSION lake_replication UPDATE TO '0.1.0-beta.5';
RESET ROLE;
SELECT pg_temp.assert_preserved('0.1.0-beta.5', 'v');
ROLLBACK;
SELECT pg_temp.assert_preserved('0.1.0-beta.4', 'r');
\echo PASS upgrade and rollback with different owners for the extension and its control schema

ALTER EXTENSION lake_replication UPDATE TO '0.1.0-beta.5';
SELECT pg_temp.assert_preserved('0.1.0-beta.5', 'v');
SELECT lake_replication.validate_runtime_state();
DO $$ BEGIN
    ASSERT (SELECT publication_mode = 'journaled' AND journal_worker_oid IS NULL AND desired_state = 'stopped'
            FROM lake_replication.worker_launch_config);
    ASSERT (SELECT target_oid = 'public.rehearsal_mirror'::regclass AND remote_relation_id = 42
            FROM lake_replication.journal_target_ownership);
    ASSERT has_column_privilege('rehearsal_reader', 'lake_replication.checkpoint_publication', 'published_lsn', 'SELECT WITH GRANT OPTION');
END $$;
SET ROLE rehearsal_reader;
DO $$ BEGIN
    ASSERT (SELECT published_lsn FROM lake_replication.checkpoints) = '0/8'::pg_lsn;
    ASSERT (SELECT row_data FROM lake_replication.initial_copy_rows) = '{"id":7}'::jsonb;
END $$;
RESET ROLE;
\echo PASS committed upgrade retains checkpoints, journal state, staged copy data and grants

SELECT lake_replication.append_initial_copy_rows(:sub_id, 42, 1, 1, '[{"id":8},{"id":9}]');
\endif
