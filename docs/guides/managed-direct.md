# Managed direct PostgreSQL-to-Iceberg replication

Use this guide for a fresh installation on one PostgreSQL 18 primary and one database. Application heaps and their mirrors share the instance. pg_lake owns the Iceberg targets in its local PostgreSQL catalog. The source connection uses IPv4 loopback. Use an explicit, unfiltered publication with every operation enabled and up to 32 ordinary heap tables. Start with a dedicated empty target schema and a frozen source schema. See the [native qualification](../qualification/native-m3-58523e2.md) for the measured workload and runtime.

## Install

Build the bundle with `make install-bundle` or unpack the signed candidate archive. Verify its checksum and recorded source revision. Install PostgreSQL 18, the pinned pg_lake runtime with pgduck and the [local catalog prerequisite](../../deploy/pg_lake/README.md), and configure object storage. The bundle includes the prerequisite source under `PG_LAKE_PREREQUISITE/`. Check the installed marker's revision, patch identity, and both library hashes before using mirror readers. Install the extension and worker files together with `./install.sh`.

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

## Recover and roll back

- After a transient storage outage, restore the dependency and watch durable progress resume. Once retries are exhausted, confirm the slot still retains the required history before disabling and enabling the subscription to start a fresh worker generation.
- If history is missing or invalidated, record the diagnosis and use [explicit rebuild](native-pressure.md#rebuild-after-history-loss). Verify the replacement in a fresh schema before moving readers. Keep the old mirror until the cutover succeeds.
- To move to journaled publication, provision it with an explicit mode, its own worker privileges, a fresh slot and a separate target schema. At a quiet source boundary verify both mirrors. Switch reader routing, keep the original target available for rollback, and remove the old registration only after the cutover is confirmed. A stopped subscription can still retain WAL.

Managed streaming, general schema evolution, distributed failover, and resuming a partially copied large snapshot are outside this standalone pilot. A local merge and passing pilot fixtures do not establish production readiness.
