# Managed direct PostgreSQL-to-Iceberg replication

Use this guide for a fresh installation on one PostgreSQL 18 primary and one database. Application heaps and their mirrors share the instance. pg_lake owns the Iceberg targets in its local PostgreSQL catalog. The source connection uses IPv4 loopback. Use an explicit, unfiltered publication with every operation enabled and up to 32 ordinary heap tables. Start with a dedicated empty target schema and a frozen source schema. See the [native qualification](../qualification/native-m3-58523e2.md) for the measured workload and runtime.

## Install

Build the bundle with `make install-bundle` or unpack the signed candidate archive. Verify its checksum and recorded source revision. Install PostgreSQL 18, the pinned pg_lake runtime with pgduck and the local catalog prerequisite, and configure object storage. The bundle includes the prerequisite instructions and source under `PG_LAKE_PREREQUISITE/`. For the patched profiles, check the installed marker's revision, patch identity, and both library hashes before using mirror readers. Install the extension and worker files together with `./install.sh --verify-profile default` for v2 or `./install.sh --verify-profile ordered-projection` for the ordered pilot. These checks require Python 3. [Local catalog prerequisite](../../deploy/pg_lake/README.md)

Configure `wal_level=logical`, include `pg_extension_base` in `shared_preload_libraries`, and allow enough sender, slot and background worker capacity for the configured subscriptions. Restart PostgreSQL before running the database commands. Earlier development installations require a fresh database and fresh mirrors. The pilot archive contains one extension installation SQL file.

### Stock pg_lake development option

For a fresh development instance with unpatched pg_lake 3.6, pgduck and the local catalog, select `./install.sh --verify-profile stock` instead. It checks module files and rejects a patchset marker. Verify the runtime build independently. This option carries no READ COMMITTED reader guarantee or pilot qualification.

After registration and bootstrap, use a dedicated login with schema USAGE and SELECT on the mirror. As an administrator allowed to change that login's database defaults, run the first command. Then connect directly as the reader to the same database for the second. Replace the example service names and mirror identifiers. Use password files for both connections.

~~~sh
psql -X 'service=lake_admin' -v configure=on -v reader_login=stock_reader \
  -v mirror_schema=iceberg_mirror -v mirror_table=orders -v timeout_seconds=60 -f STOCK_READER.sql
psql -X 'service=lake_reader' -v reader_login=stock_reader \
  -v mirror_schema=iceberg_mirror -v mirror_table=orders -v timeout_seconds=60 -f STOCK_READER.sql
~~~

The script checks the named mirror and changes only database-specific login defaults. It leaves passwords and grants untouched. Verify each mirror separately. Recycle existing connections. Defaults can be overridden, so restrict access independently and begin every pooled read with `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY`. Bound the entire transaction including idle time. Check that orphan file retention exceeds this lifetime with a safety margin using `python3 check-native.py --max-reader-seconds 90` as the monitoring administrator. See `NATIVE_PRESSURE.md` in the bundle.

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

Before registering the subscription, inspect the source schema as a
replication administrator.

~~~sql
SELECT source_schema, source_table, table_issues, column_issues
FROM lake_replication.inspect_native_snapshot_schema('orders_pub');
~~~

The query reads the current catalogs and returns one row per publication
table. `table_issues` lists conditions such as row security, inheritance,
unsupported replica identity settings, or source names that would map to the
same mirror name. `column_issues` lists issues by column name, including
identity or generated columns, nondefault collation, unsupported types, and
numeric precision or scale outside the bootstrap limits. An empty array and
object mean the catalog checks found no issues for that table. The worker still
validates the bootstrap under its own fences and checks the target schema,
credentials, and available resources.

Fresh development installs default to `lake_snapshot_mode = 'bounded'`.
For a new native subscription, a provider-authorized administrator can include
`lake_snapshot_mode = 'resumable'` in the CREATE SUBSCRIPTION options.
Create the target schema first. This experimental selection is recorded
before launcher dispatch and cannot be toggled with ALTER. Journaled
subscriptions do not accept this option. Inspect `snapshot_mode` in
`lake_replication.native_subscription_status` to confirm selection.

Use this mode only with a dedicated, trusted worker login. It supplies
both the staged values and verification input. Separate connections check
copy errors but a compromised worker could supply matching incorrect data.
The installer binds controller calls to the subscription, registered login
and generation. Limit access to the worker credentials accordingly.

Resumable copy requires 1 to 32 permanent heaps with distinct names, default
replica identity, one smallint, integer or bigint primary key and ordinary
boolean, smallint, integer, bigint or text columns. Pages contain up to
1,024 rows. A replacement copier resumes from committed pages while the
original keeper holds the export. Loss of the initializer or exporter
requires a fresh snapshot. Budget space for staging, activation and retained
WAL. This mode has development coverage only.

### Delegated administration on managed PostgreSQL

The provider must first install and preload the extension, supply launcher
and worker binaries, configure pg_lake and storage, and allow a local
replication login and password authentication for the service. A SQL administrator
cannot install those components using role membership alone. Availability
on an Aiven service requires provider confirmation and runtime testing.

#### Database administrator workflow

For a fresh development install, the provider can grant
`lake_replication_admin` once to a trusted database administrator such as
`avnadmin`. The extension checks privileges and does not depend on that
login name. Connect directly as that administrator. This workflow needs
CREATE on the database and CREATEROLE to create the dedicated worker, or
direct ADMIN OPTION on an existing dedicated worker. Use a non-superuser
worker login without role memberships, replication, database creation,
role creation or RLS bypass privileges.

The following assumes the administrator owns the publication, source
tables and existing target schema. The source login is a separate
non-superuser replication login with the source grants shown above.
For a new worker, create the login and use the psql password prompt.

~~~sql
CREATE ROLE orders_worker LOGIN;
\password orders_worker
GRANT USAGE ON SCHEMA public TO orders_worker;
GRANT SELECT ON public.orders TO orders_worker;
~~~

From the unpacked archive, run this read-only check as the administrator
before registering credentials. Supply names only.

~~~sh
psql -X -v worker_login=orders_worker -v source_login=orders_source \
  -v publication=orders_pub -v destination_schema=orders_mirror \
  -f MANAGED_ADMIN_CHECK.sql
~~~

Resolve failed checks and review unverified items with the provider.
A `slot_wal_retention` warning allows setup to proceed. Review the
[slot retention policy](native-pressure.md#slot-retention-and-provider-responsibilities)
and verify disk alerts and outage response before production use.
The script cannot confirm SCRAM connectivity, worker execution or storage
access. Verify these with a disposable subscription before using live data.

Use the same worker password in a parameterized client call to
`SELECT lake_replication.set_native_worker_credentials($1::name,$2::text)`.
Then call
`SELECT lake_replication.set_native_source_credentials($1::name,$2::name,$3::text)`
with the worker name, source login and source password as bound parameters.
Use a provider-provisioned replication login with SCRAM on IPv4 loopback.
The `lake_local` connection uses this database and the local port.
Omit `lake_credential_file` when creating the subscription.

~~~sql
CREATE SUBSCRIPTION orders_to_iceberg
  CONNECTION 'lake_local'
  PUBLICATION orders_pub
  WITH (lake_target='iceberg', lake_target_schema='orders_mirror',
        lake_native_worker='orders_worker', lake_snapshot_mode='resumable');
~~~

The launcher reads the worker password from a private RLS-protected table
and passes it over a pipe. The supervisor uses separate pipes for native
child credentials. Passwords remain recoverable in PostgreSQL storage and
physical backups. Protect database access, bind parameters, statement logs
and SQL history. Both stored passwords are excluded from extension data
dumps. Inline connection strings still expose source secrets in DDL and
can carry them into logical backups.
Do not use live credentials until provider logging is reviewed.

Disable and wait for the worker to stop before rotating both the login
password and its stored copy. Coordinate the replication login change
with the provider and repeat the parameterized call for the same source
identity. Enable to start a new generation. After DROP,
call `SELECT lake_replication.clear_native_worker_credentials('orders_worker')`
to remove both passwords before retiring the role. Reprovision credentials after a logical restore.
This path is for one trusted administrative domain. It does not grant
permission to install server components, upgrade the extension or manage
provider resources.

#### Revoke and restore SQL-managed worker access

The SQL-managed worker depends on the original administrator retaining
effective `lake_replication_admin` membership, direct ADMIN OPTION on the
dedicated worker and a valid login. The worker must keep the restricted
login attributes listed above. The launcher checks these conditions on
each poll. Publication and control operations also check authorization
at admission. An already admitted transaction can finish.

After revocation, keep the grant withdrawn until the provider confirms
that the subscription is stopped, its supervisor has exited and the slot
is inactive. Busy rows are retried on subsequent polls. A revoke and
re-grant between polls can escape detection. For planned maintenance,
disable and drain the subscription first. Monitor retained WAL while
the subscription is stopped.

After the launcher records a stop, restoring the grants alone leaves it
stopped. Verify the original login identities and slot health, then run
`ALTER SUBSCRIPTION orders_to_iceberg ENABLE`. Check that the new generation
publishes pending changes. Rebuild separately if slot history was lost.

#### Restricted operator workflow

The provider can authorize a dedicated non-superuser operator on a fresh
development install. The following example assumes that the roles, target
schema, publication and credential file already exist. Run these provisioning
statements as the extension owner.

~~~sql
GRANT lake_replication_native_operator TO orders_operator;
INSERT INTO lake_replication.native_delegations
    (operator_oid, worker_oid, source_login, publication_oid, target_namespace, credential_file)
VALUES ('orders_operator'::regrole, 'orders_worker'::regrole, 'orders_source'::regrole,
        (SELECT oid FROM pg_publication WHERE pubname='orders_pub'),
        'orders_mirror'::regnamespace, '/etc/lake_replication/orders.env');
~~~

Connect directly as `orders_operator`. Use the native CREATE below with
the matching roles, publication, schema and credential path. Source discovery
runs as the caller and requires actual password authentication on loopback.
The operator can disable, enable and drop its native subscription. The
provider manages credential changes and can revoke the binding by deleting
its row. Removal prevents further delegated actions and leaves running
replication in place. Recreate grants after restore or object replacement.

The operator needs no direct privileges on credential, registration, launch
or delegation tables. Keep the broader `lake_replication_admin` role separate.
It includes access to source credentials across the database. Use a separate
trusted administrator for measurements and monitoring. This example
assumes a single trusted deployment per database.

### Snapshot measurements

For development testing of resumable copy, administrators
with SELECT on the sources can also run
`SELECT * FROM lake_replication.measure_native_keeper_input('orders_pub');`.
This advisory scan does not enable resumable copy. It checks the whole
publication for incompatible schemas before reading rows, counts JSONB text
bytes including array framing and charges two bytes per empty heap. The
defaults are 250,000 rows and 128 MiB across the publication. Optional
second and third arguments lower those limits in rows and bytes. A single
row including framing must fit 1 MiB. On `unsupported_schema`, `page_limit`,
`row_limit` or `byte_limit`, `blocking_source` identifies the first failing
table and the totals cover only the work measured so far. `within_limits`
applies to this statement snapshot. It makes no reservation and cannot
predict subsequent writes, resource pressure or activation success. Use
a statement timeout and the bounded measurement below for ordinary installs.

Measure the publication as a replication administrator with SELECT on its
source tables. This query holds ordinary read locks and converts rows to
JSONB. Run it with an appropriate statement timeout on a busy primary.

~~~sql
SELECT * FROM lake_replication.measure_native_snapshot('orders_pub');
~~~

`within_limits` means the measured input fits 100,000 rows and 64 MiB across
the publication. With `row_limit` or `byte_limit` the reported counts stop
at the first excess row. Do not start bounded bootstrap on that input.
Pass smaller row and byte limits as the second and third arguments when
testing a lower budget. The separate `estimated_copy_bytes` measures table
storage for admission. Both preflight queries are advisory and leave slot
creation and capacity reservation to the managed path. The worker measures
the actual exported snapshot.

For the ordered pilot, first install the ordered projection prerequisite as
described in `PG_LAKE_PREREQUISITE/README.md`. In the application database,
run the following as a superuser before starting the dedicated publisher.
Substitute the actual database name for `application`.

~~~sql
ALTER ROLE orders_worker IN DATABASE application SET lake_direct.selective_stats = on;
~~~

The pilot setting applies on the next login. Keep it off for readers,
grouped publishers and journaled workers. Check reader settings separately.
The original v2 profile missed the ordered one-hour drain target.

Create `/etc/lake_replication/orders.env` with mode `0600`, owned by the PostgreSQL operating-system account. Set `LAKE_DESTINATION_USER=orders_worker`, `LAKE_DESTINATION_PASSWORD` to the worker's password, and `LAKE_DESTINATION_TLS_MODE=disable` for localhost. Keep source and worker credentials separate. Supply the source password through the trusted subscription DDL session and protect SQL history, logs and backups that can contain it.

~~~sql
CREATE SUBSCRIPTION orders_to_iceberg
  CONNECTION 'host=127.0.0.1 port=5432 dbname=application user=orders_source password=replace-me sslmode=disable'
  PUBLICATION orders_pub
  WITH (lake_target='iceberg', lake_target_schema='orders_mirror',
        lake_native_worker='orders_worker',
        lake_credential_file='/etc/lake_replication/orders.env');

SELECT subscription_name, publication_strategy, schema_evolution, service_state, slot_health,
       published_lsn, replay_floor, confirmed_flush_lsn, recovery_action
FROM lake_replication.native_subscription_status;
~~~

The omitted publication mode selects native direct. A native registration requires a dedicated worker login without superuser, replication or journal-worker role membership. The controller owns slot creation and reserves the target schema. Ordered publication is the initial strategy, with a one-second collection window and a 32-commit cap. Grouped publication requires a stopped subscription, an explicit call to `lake_replication.set_native_publication_strategy(subscription_id, 'grouped')`, and an eligible table shape. Remote sources use `lake_publication_mode='journaled'` and the journal worker procedure. Ordinary PostgreSQL subscriptions omit `lake_target`.

Verify the initial copy and one application commit at a quiet source boundary. Compare source and mirror rows in both directions with `EXCEPT ALL`. Confirm that the native receipt, replay floor and confirmed flush agree once drained. An unavailable object store can hold outstanding changes in source WAL. Configure [native pressure alerts and snapshot admission](native-pressure.md) and monitor free space on the filesystem that actually holds `pg_wal`.

## Add nullable columns in development

Fresh native subscriptions default to `lake_schema_evolution='strict'`.
To try automatic additions, include `lake_schema_evolution='additive'` in
the `WITH` options of the original `CREATE SUBSCRIPTION`. The policy is fixed
at creation and requires ordered native publication. Wait for initial copy
and CDC activation before changing the source.

Run the migration as the source table owner at `READ COMMITTED`. For example,
with the orders subscription above, use

~~~sql
ALTER TABLE public.orders ADD COLUMN delivery_country text;
SELECT delivery_country FROM orders_mirror.orders LIMIT 1;
~~~

The mirror column appears at DDL commit. Existing rows read as null.
New values arrive through normal CDC. The administrator can verify the policy
in `lake_replication.native_subscription_status.schema_evolution`.

Append nullable columns at the end of the table. Use the ordinary type
collation and omit defaults, constraints, identity and generated expressions.
The [local typed tests](../qualification/m4-development.md#typed-additions-and-streamed-replay)
cover the following built-in types.

| Family | Types |
| --- | --- |
| Integers and boolean | `smallint`, `integer`, `bigint`, `boolean` |
| Other numbers | `real`, `double precision`, `numeric(p,s)` with precision 1–38 and scale 0–p |
| Strings and binary | `text`, `varchar(n)`, `char(n)`, `bytea` |
| Time | `date`, `timestamp`, `timestamptz` |
| Other | `uuid`, `jsonb` |

PostgreSQL lengths, precision and scale carry over to the mirror columns.
Unconstrained `numeric`, `json`, arrays and custom types are outside this
subset. Keep the source and mirror otherwise unchanged.

**The migration now depends on the mirror.** PostgreSQL locks both tables
and updates the mirror even when replication is disabled. Mirror DDL errors
or unsupported changes such as dropping a column can abort the source
migration. A rollback discards the mirror change too. Set a migration
`lock_timeout` appropriate for the application. A long-running mirror
reader can delay both the migration and source writes waiting behind it.
If storage fails during the migration, restore service and inspect
[both schemas](#inspect-frozen-schema-drift) before retrying.
[Lock and outage tests](../qualification/schema-contention.md) cover
a paused subscription. With active publication, the worker locks all mapped
source tables for schema checks. A migration on one can delay publication of
changes to another. Lock tables in the same order across migrations. On
SQLSTATE `40P01`, roll back and retry the complete transaction in that order.
[Active migration results](../qualification/schema-contention.md#cross-table-appends-with-active-cdc)
cover two tables. Test migration scripts on a disposable database first. Keep the pilot on strict mode and rebuild
for incompatible changes.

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

### Testing readers on stock pg_lake

The [stock publisher test](../qualification/stock-pg-lake.md) passed on a
local catalog. The [reader test](../qualification/stock-reader.md) found
mixed versions within one `READ COMMITTED` statement when scans took
separate snapshots. For local experiments that need a consistent view across
mirrors, keep the query in a short transaction on one connection.

~~~sql
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SELECT * FROM orders_mirror.orders LIMIT 10;
COMMIT;
~~~

End the transaction before polling for newer data. For a dedicated login
you can set initial defaults for new PostgreSQL sessions.

~~~sql
ALTER ROLE orders_reader IN DATABASE application
  SET default_transaction_isolation = 'repeatable read';
ALTER ROLE orders_reader IN DATABASE application
  SET default_transaction_read_only = on;
~~~

Recycle existing pool connections after changing defaults. In transaction
pools, keep the explicit `BEGIN` above on every checkout. A returning
PgBouncer client can restore its own settings after a server reset.
[Pool test](../qualification/stock-reader.md#transaction-pooling)

**Retain old files longer than reader transactions.** A PostgreSQL snapshot
can still refer to files that Iceberg has queued for deletion. On PostgreSQL
18, set `transaction_timeout` for the reader role to a finite application
limit that includes idle time. Give cleanup a longer retention period with
a safety margin. Check the maintenance session before manual cleanup using
the [retention check](../../deploy/pg_lake/README.md#check-reader-retention).
Keep automatic maintenance and object-store lifecycle policies aligned.
Zero orphan retention caused [HTTP 404 during reads](../qualification/stock-expiry.md)
even though publication was healthy.

The qualified
`READ COMMITTED` profile still requires the statement snapshot patch.

## Switch application readers and roll back

This example switches read traffic from the direct subscription `orders_to_iceberg` to the explicit journaled subscription `orders_journal`. Application write connections continue to use the source heaps. Give the journaled subscription its own worker, credentials, slot and target schema `orders_journal_mirror`. Apply the bundled `WORKER_GRANTS.sql` with the journal worker and target schema parameters described in `WORKER_GRANTS.md`. Register the same source publication with `lake_publication_mode='journaled'`, `lake_journal_worker='orders_journal_worker'` and the journal worker's credential file. Replace the login with the assigned `LAKE_DESTINATION_USER`. Wait for both initial copies to finish. [Journaled setup](local-iceberg.md#setup)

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

After a PostgreSQL crash, `confirmed_flush_lsn` can return to an older
persisted slot position. Check `slot_health`, `restart_lsn`, `replay_floor`
and `published_lsn` together. If the slot still retains the required WAL,
let the worker reconcile with the durable receipt. Avoid manually advancing
the slot. Verify exact rows and convergence once the backlog drains.
[Recovery evidence](../qualification/managed-recovery.md#slot-feedback-after-crash-recovery)

- After a transient storage outage, restore the dependency and watch durable progress resume. Once retries are exhausted, confirm the slot still retains the required history before disabling and enabling the subscription to start a fresh worker generation.
- If history is missing or invalidated, record the diagnosis and use [explicit rebuild](native-pressure.md#rebuild-after-history-loss). Verify the replacement in a fresh schema before moving readers. Keep the old mirror until the cutover succeeds.

### Inspect frozen schema drift

Use the following query as a replication administrator with the subscription ID
from `lake_replication.native_subscription_status`. It reads the stored mappings
and the current local catalogs. It can run in a read-only transaction.

~~~sql
SELECT source_oid::regclass AS source_table, target_oid::regclass AS mirror_table,
       status, issues, nullable_append_columns
FROM lake_replication.native_schema_status(42);
~~~

Each mapped table reports `unchanged`, `drift`, or `nullable_append_candidate`.
The candidate status identifies live columns appended after the frozen source
columns with a supported built-in type and ordinary type collation, and no
default, identity, generated expression, or `NOT NULL` constraint.
The existing source columns and replica identity, publication, and mirror must
still match the frozen contract. `issues` gives the catalog differences the
function observed. A dropped relation can appear as a numeric OID in the output.
`unregistered`, `not_activated`, and `invalid_control` report that a frozen
mapping comparison is unavailable for the subscription.

A candidate describes the catalog shape at the time of the query. For a
development rehearsal, `lake_replication.check_native_nullable_append(subscription_id, verified_boundary)`
rechecks the shape after the worker has drained and stopped. This check requires
a READ COMMITTED transaction on the original primary. It locks the lifecycle and
publication control rows and takes a `SHARE` lock on each registered source
table without waiting. The inactive slot's confirmed flush, the publication
receipt and its replay floor must exactly match the verified end LSN.

Acquire and retain the cooperative writer fence in the same controller session
before [establishing the quiet boundary](#establish-a-quiet-boundary). For each
registered source in OID order, take
`pg_advisory_lock(0x4C534243, (source_oid::bigint - 2147483648)::integer)`.
Cooperating writers take the corresponding `pg_advisory_xact_lock_shared`
before touching a source table in their transaction. Pause any other writers
and source DDL through the check. The check confirms that the session holds the
fences when it runs. Establishing the boundary and keeping the fences held
through drain and stop are part of the rehearsal. Release the session locks
explicitly when the rehearsal ends.

The check returns candidate table OIDs and appended column names. It observes
the mirror catalog at the time of revalidation and takes no mirror lock.

The extension owner has a private development helper for proving the stopped
boundary before either schema changes. Under source write locks it flushes a
WAL marker and peeks at the publication's slot through that point. Any decoded
transaction after the supplied receipt blocks the rehearsal. The helper
refuses a WAL span above 64 MiB from the slot restart position and requests
at most 1,024 output messages. PostgreSQL checks the message limit between
WAL records. A missing endpoint always blocks the change. The helper then
rechecks and locks the stopped lifecycle state. Peeking preserves confirmed
flush and the helper leaves the publication receipt unchanged. The PostgreSQL
heap fixture exercises the proof. A separate installed rehearsal uses the
private owner function `append_native_nullable_text` to pin a local Iceberg
target, append one nullable text column to both relations and refresh the
frozen mapping in one transaction. This requires exclusive operational control
over writers, DDL and slot consumers throughout the rehearsal.

Use a fresh subscription and mirror for schema changes in this pilot. The
worker continues to enforce the frozen schema.

The development bundle provides [opt-in managed streaming](native-pressure.md#configure-managed-streaming) after bootstrap. Streaming, general schema evolution, distributed failover and resuming a partially copied large snapshot remain outside the qualified standalone pilot. A local merge and passing pilot fixtures do not establish production readiness.
