\set ON_ERROR_STOP on
-- Run with psql in the destination database as a DBA with existing read access.
-- Optionally supply -v subscription_id=ID to inspect one subscription.
\if :{?subscription_id}
\else
    \set subscription_id ''
\endif

BEGIN READ ONLY;
SET LOCAL search_path = pg_catalog, pg_temp;

SELECT s.subscription_id,
       s.subscription_name,
       policy.enabled AS cleanup_enabled,
       policy.retention_interval,
       policy.cleanup_interval,
       policy.max_transactions_per_run,
       boundary.safe_cleanup_lsn,
       maintenance.last_completed_at AS last_cleanup_completed_at,
       maintenance.failures AS cleanup_failures,
       journal.staged_transactions,
       journal.publishing_transactions,
       journal.published_transactions,
       journal.published_eligible_transactions,
       journal.oldest_unpublished_age,
       journal.oldest_published_age,
       journal_changes.retained_journal_changes,
       journal_batches.retained_journal_batches,
       copies.copying_tables,
       copies.failed_copy_tables,
       copies.completed_copy_tables,
       copies.oldest_pending_copy_age,
       copies.oldest_completed_copy_age,
       copies.pending_copy_rows,
       copies.completed_copy_rows,
       streams.incomplete_streams,
       stream_changes.retained_stream_changes,
       streams.oldest_incomplete_stream_age
FROM lake_replication.subscriptions s
LEFT JOIN lake_replication.worker_launch_config launch USING (subscription_id)
LEFT JOIN lake_replication.checkpoints checkpoint USING (subscription_id)
LEFT JOIN lake_replication.journal_maintenance_policies policy USING (subscription_id)
LEFT JOIN lake_replication.journal_maintenance_status maintenance USING (subscription_id)
CROSS JOIN LATERAL (
    SELECT least(checkpoint.published_lsn, checkpoint.acknowledged_lsn) AS safe_cleanup_lsn,
           statement_timestamp() - policy.retention_interval AS cutoff
) boundary
CROSS JOIN LATERAL (
    SELECT count(*) FILTER (WHERE t.state = 'staged') AS staged_transactions,
           count(*) FILTER (WHERE t.state = 'publishing') AS publishing_transactions,
           count(*) FILTER (WHERE t.state = 'published') AS published_transactions,
           count(*) FILTER (
               WHERE policy.enabled AND t.state = 'published'
                 AND t.end_lsn <= boundary.safe_cleanup_lsn
                 AND t.published_at <= boundary.cutoff
           ) AS published_eligible_transactions,
           statement_timestamp() - min(t.staged_at)
               FILTER (WHERE t.state <> 'published') AS oldest_unpublished_age,
           statement_timestamp() - min(t.published_at)
               FILTER (WHERE t.state = 'published') AS oldest_published_age
    FROM lake_replication.transactions t
    WHERE t.subscription_id = s.subscription_id
) journal
CROSS JOIN LATERAL (
    SELECT count(*) AS retained_journal_changes
    FROM lake_replication.transactions t
    JOIN lake_replication.changes c USING (transaction_id)
    WHERE t.subscription_id = s.subscription_id
) journal_changes
CROSS JOIN LATERAL (
    SELECT count(*) AS retained_journal_batches
    FROM lake_replication.batches b
    WHERE b.subscription_id = s.subscription_id
) journal_batches
CROSS JOIN LATERAL (
    SELECT count(*) FILTER (WHERE i.state = 'copying') AS copying_tables,
           count(*) FILTER (WHERE i.state = 'error') AS failed_copy_tables,
           count(*) FILTER (WHERE i.state = 'ready') AS completed_copy_tables,
           statement_timestamp() - min(i.started_at)
               FILTER (WHERE i.state <> 'ready') AS oldest_pending_copy_age,
           statement_timestamp() - min(i.completed_at)
               FILTER (WHERE i.state = 'ready') AS oldest_completed_copy_age,
           coalesce(sum(legacy.row_count + chunks.row_count)
               FILTER (WHERE i.state <> 'ready'), 0) AS pending_copy_rows,
           coalesce(sum(legacy.row_count + chunks.row_count)
               FILTER (WHERE i.state = 'ready'), 0) AS completed_copy_rows
    FROM lake_replication.initial_copies i
    CROSS JOIN LATERAL (
        SELECT count(*) AS row_count
        FROM lake_replication.initial_copy_legacy_rows r
        WHERE r.subscription_id = i.subscription_id
          AND r.remote_relation_id = i.remote_relation_id
          AND r.relation_schema_version = i.relation_schema_version
    ) legacy
    CROSS JOIN LATERAL (
        -- At the maximum bigint ordinal the exclusive upper bound is unbounded.
        SELECT coalesce(sum(coalesce(upper(c.row_span)::numeric, 9223372036854775808)
                            - lower(c.row_span)), 0) AS row_count
        FROM lake_replication.initial_copy_chunks c
        WHERE c.subscription_id = i.subscription_id
          AND c.remote_relation_id = i.remote_relation_id
          AND c.relation_schema_version = i.relation_schema_version
    ) chunks
    WHERE i.subscription_id = s.subscription_id
) copies
CROSS JOIN LATERAL (
    SELECT count(*) AS incomplete_streams,
           statement_timestamp() - min(t.started_at) AS oldest_incomplete_stream_age
    FROM lake_replication.streamed_transactions t
    WHERE t.subscription_id = s.subscription_id
) streams
CROSS JOIN LATERAL (
    SELECT count(*) AS retained_stream_changes
    FROM lake_replication.streamed_changes c
    WHERE c.subscription_id = s.subscription_id
) stream_changes
WHERE coalesce(launch.publication_mode, 'journaled') = 'journaled'
  AND s.subscription_id = coalesce(nullif(:'subscription_id', '')::bigint, s.subscription_id)
ORDER BY s.subscription_id;

COMMIT;
