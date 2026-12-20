# Managed direct PostgreSQL-to-Iceberg replication

Use this guide for a fresh installation on one PostgreSQL 18 primary and one database. Application heaps and their mirrors share the instance. pg_lake owns the Iceberg targets in its local PostgreSQL catalog. The source connection uses IPv4 loopback. Use an explicit, unfiltered publication with every operation enabled and up to 32 ordinary heap tables. Start with a dedicated empty target schema and a frozen source schema. See the [native qualification](../qualification/native-m3-58523e2.md) for the measured workload and runtime.

## Install

Build the bundle with `make install-bundle` or unpack the signed candidate archive. Verify its checksum and recorded source revision. Install PostgreSQL 18, the pinned pg_lake runtime with pgduck and the local catalog prerequisite, and configure object storage. The bundle includes the prerequisite instructions and source under `PG_LAKE_PREREQUISITE/`. Check the installed marker's revision, patch identity, and both library hashes before using mirror readers. Install the extension and worker files together with `./install.sh`. [Local catalog prerequisite](../../deploy/pg_lake/README.md)

Configure `wal_level=logical`, include `pg_extension_base` in `shared_preload_libraries`, and allow enough sender, slot and background worker capacity for the configured subscriptions. Restart PostgreSQL before running the database commands. Earlier development installations require a fresh database and fresh mirrors. The pilot archive contains one extension installation SQL file.

## Register and verify

In the source and destination database, run the following as the installation administrator. This example uses an existing `public.orders` heap with a primary key. Set login passwords and corresponding loopback SCRAM rules before registering the subscription. The source login needs enough access to identify the instance and timeline through the PostgreSQL control functions.

~~~sql
CREATE EXTENSION pg_lake CASCADE;
CREATE EXTENSION lake_replication CASCADE;
CREATE ROLE orders_source LOGIN REPLICATION;
CREATE ROLE orders_worker LOGIN;
GRANT SELECT ON public.orders TO orders_source, orders_worker;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system(),
    pg_catalog.pg_control_checkpoint() TO orders_source;
CREATE PUBLICATION orders_pub FOR TABLE public.orders;
CREATE SCHEMA orders_mirror;
~~~

Create `/etc/lake_replication/orders.env` with mode `0600`, owned by the PostgreSQL operating-system account. Set `LAKE_DESTINATION_USER=orders_worker`, `LAKE_DESTINATION_PASSWORD` to the worker's password, and `LAKE_DESTINATION_TLS_MODE=disable` for localhost. Keep source and worker credentials separate. Supply the source password through the trusted subscription DDL session and protect SQL history, logs and backups that can contain it.

~~~sql
CREATE SUBSCRIPTION orders_to_iceberg
  CONNECTION 'host=127.0.0.1 port=5432 dbname=application user=orders_source password=replace-me sslmode=disable'
  PUBLICATION orders_pub
  WITH (lake_target='iceberg', lake_target_schema='orders_mirror',
        lake_native_worker='orders_worker',
        lake_credential_file='/etc/lake_replication/orders.env');

SELECT subscription_name, publication_strategy, service_state, slot_health,
       published_lsn, replay_floor, confirmed_flush_lsn, recovery_action
FROM lake_replication.native_subscription_status;
~~~

The omitted publication mode selects native direct. A native registration requires a dedicated worker login without superuser, replication or journal-worker role membership. The controller owns slot creation and reserves the target schema. Ordered publication is the initial strategy, with a one-second collection window and a 32-commit cap. Grouped publication requires a stopped subscription, an explicit call to `lake_replication.set_native_publication_strategy(subscription_id, 'grouped')`, and an eligible table shape. Remote sources use `lake_publication_mode='journaled'` and the journal worker procedure. Ordinary PostgreSQL subscriptions omit `lake_target`.

Verify the initial copy and one application commit at a quiet source boundary. Compare source and mirror rows in both directions with `EXCEPT ALL`. Confirm that the native receipt, replay floor and confirmed flush agree once drained. An unavailable object store can hold outstanding changes in source WAL. Configure [native pressure alerts and snapshot admission](native-pressure.md) and monitor free space on the filesystem that actually holds `pg_wal`.

## Configure readers

After bootstrap, give a dedicated reader login only the mirror access it needs. Use the installed prerequisite and test from a new authenticated session before cutover.

~~~sql
CREATE ROLE orders_reader LOGIN;
GRANT USAGE ON SCHEMA orders_mirror TO orders_reader;
GRANT SELECT ON orders_mirror.orders TO orders_reader;
ALTER ROLE orders_reader IN DATABASE application SET default_transaction_read_only=on;
ALTER ROLE orders_reader IN DATABASE application SET lake_direct.statement_snapshot='on';
~~~

Keep this setting scoped to that reader login and database. The qualification checks concurrent cross-table reads under READ COMMITTED. Verify the runtime marker in addition to the session setting. A setting displayed by PostgreSQL alone does not identify the native library it loaded.

## Switch application readers and roll back

This example switches read traffic from the direct subscription `orders_to_iceberg` to the explicit journaled subscription `orders_journal`. Application write connections continue to use the source heaps. Give the journaled subscription its own worker, credentials, slot and target schema `orders_journal_mirror`. Apply the bundled `WORKER_GRANTS.sql` with the journal worker and target schema parameters described in `WORKER_GRANTS.md`. Register the same source publication with `lake_publication_mode='journaled'` and the journal worker's credential file. Wait for both initial copies to finish. [Journaled setup](local-iceberg.md#setup)

Record the current application and pool routing configuration. Keep the original subscription, slot and mirror available through the rollback window. Give the dedicated reader the required schema usage and table reads on both routes. Replace the example names with your own.

~~~sql
GRANT USAGE ON SCHEMA orders_journal_mirror TO orders_reader;
GRANT SELECT ON orders_journal_mirror.orders TO orders_reader;
~~~

### Establish a quiet boundary

1. Pause writes to the published source tables and wait for in-flight write transactions to finish. With other writers paused, commit one ordinary application transaction that changes a published row you can identify in both mirrors. Immediately before COMMIT, record `pg_current_xact_id()::xid::text` and `pg_current_wal_insert_lsn()` from that transaction. These give the decoded transaction ID and a lower bound on its end LSN. Keep writers paused through verification and the routing smoke test.

   ~~~sql
   BEGIN;
   -- Apply the identifiable source change here.
   SELECT pg_current_xact_id()::xid::text AS boundary_xid,
          pg_current_wal_insert_lsn() AS boundary_floor;
   COMMIT;
   ~~~

2. As the database administrator, check the marker transaction in the journal. Set the psql variables `boundary_xid` and `boundary_floor` to the values above. The query must return the intended transaction and `drained = true`. If the transaction record has already been pruned, establish a fresh boundary.

   ~~~sql
   SELECT t.end_lsn, c.staged_lsn, c.published_lsn, r.confirmed_flush_lsn,
          t.state = 'published'
            AND c.published_lsn >= t.end_lsn
            AND r.confirmed_flush_lsn BETWEEN t.end_lsn AND c.staged_lsn
            AND r.datoid = (SELECT oid FROM pg_database WHERE datname = current_database())
            AND r.active AND r.invalidation_reason IS NULL
            AND r.wal_status IN ('reserved', 'extended') AS drained
   FROM lake_replication.subscriptions s
   JOIN lake_replication.transactions t USING (subscription_id)
   JOIN lake_replication.checkpoints c USING (subscription_id)
   JOIN pg_catalog.pg_replication_slots r USING (slot_name)
   WHERE s.subscription_name = 'orders_journal'
     AND t.xid = :'boundary_xid'::bigint
     AND t.end_lsn > :'boundary_floor'::pg_lsn;
   ~~~

3. Set `boundary_lsn` to the returned `end_lsn`. Require the direct receipt, replay floor and confirmed flush to agree at or beyond that boundary. Journal feedback can lead final publication because it follows durable journal admission. The journal query checks both positions independently.

   ~~~sql
   SELECT published_lsn, replay_floor, confirmed_flush_lsn, restart_lsn,
          service_state = 'running' AND slot_health = 'ready' AND slot_active
            AND published_lsn = replay_floor AND replay_floor = confirmed_flush_lsn
            AND published_lsn >= :'boundary_lsn'::pg_lsn AS drained
   FROM lake_replication.native_subscription_status
   WHERE subscription_name = 'orders_to_iceberg';
   ~~~

4. Compare every published table in both directions against the source. This example assumes identical column order and compatible types. Use matching explicit projections if the physical column order differs. Both results must be true.

   ~~~sql
   BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
   SELECT NOT EXISTS (
       (TABLE public.orders EXCEPT ALL TABLE orders_mirror.orders)
       UNION ALL (TABLE orders_mirror.orders EXCEPT ALL TABLE public.orders)
   ) AS direct_matches,
   NOT EXISTS (
       (TABLE public.orders EXCEPT ALL TABLE orders_journal_mirror.orders)
       UNION ALL (TABLE orders_journal_mirror.orders EXCEPT ALL TABLE public.orders)
   ) AS journal_matches;
   COMMIT;
   ~~~

Save the boundary, both position samples and equality results. Keep the current routing while any check fails.

### Move the application read pool

1. Pause new checkouts and drain in-flight reader transactions. Change the application's reader endpoint, login configuration or query schema as appropriate. For unqualified queries that use the login's database default, run the following as the administrator. Check for startup options or pool initialization SQL that override the default. Change explicit schema qualifications in the application if it uses them.

   ~~~sql
   ALTER ROLE orders_reader IN DATABASE application
       SET search_path = orders_journal_mirror, pg_catalog;
   ~~~

2. Recycle the pool's PostgreSQL server sessions and prepared statement state. Changing a role default applies to new PostgreSQL sessions. Reconnecting only to the pool can still borrow an old server session. Keep the statement-snapshot and read-only settings scoped to the reader role. Give readers schema usage without CREATE privileges in the selected schema.
3. Run representative reads through the application pool using its actual reader credentials. Check each pool instance and its resolved table identities. Verify the marker row and exercise a multi-table query if the application uses one. Adjust the expected schema in this query for rollback.

   ~~~sql
   SELECT current_user, current_database(), current_schema(),
          current_setting('transaction_read_only') AS read_only,
          current_setting('lake_direct.statement_snapshot') AS statement_snapshot,
          to_regclass('orders') = 'orders_journal_mirror.orders'::regclass AS correct_route;
   ~~~

4. Resume reader checkouts and source writers after the smoke tests pass. Monitor application read errors, publication progress and [WAL pressure](native-pressure.md). Keep both paths publishing through the rollback window when resources allow. If you disable direct while journaled readers are active, its mirror stops changing and its slot may retain WAL. Check the slot's retained history and free space on the WAL filesystem during that window.

### Restore the previous route

If the switch fails while writers are paused, restore the recorded route, recycle server sessions and smoke-test the original mirror at the verified boundary before resuming traffic. If source writes resumed, establish a new quiet boundary. Enable direct if it was stopped, then verify exact rows and durable feedback at the new boundary before returning readers to it. If history is missing or invalidated, keep readers on the verified route and [rebuild the direct mirror](native-pressure.md#rebuild-after-history-loss). To reverse the example login default, run:

~~~sql
ALTER ROLE orders_reader IN DATABASE application
    SET search_path = orders_mirror, pg_catalog;
~~~

When the rollback window closes, confirm all pooled sessions have left the retired route. Record its slot and target identities, then drop the retired subscription. Verify that its slot and registration are gone and the active subscription still publishes. Dropping a subscription preserves its mirror tables. Remove those separately when their retention is no longer needed.

The [installed rehearsal](../qualification/native-direct-default-53a21f7.md#reader-cutover-and-rollback-rehearsal) covered both quiet-boundary switches, fresh authenticated reader sessions, retained slot positions and subscription cleanup. It verified that existing sessions kept their previous route. Rehearse the actual application's routing, pool recycling and smoke tests in the target deployment.

## Recover the subscription

- After a transient storage outage, restore the dependency and watch durable progress resume. Once retries are exhausted, confirm the slot still retains the required history before disabling and enabling the subscription to start a fresh worker generation.
- If history is missing or invalidated, record the diagnosis and use [explicit rebuild](native-pressure.md#rebuild-after-history-loss). Verify the replacement in a fresh schema before moving readers. Keep the old mirror until the cutover succeeds.

Managed streaming, general schema evolution, distributed failover, and resuming a partially copied large snapshot are outside this standalone pilot. A local merge and passing pilot fixtures do not establish production readiness.
