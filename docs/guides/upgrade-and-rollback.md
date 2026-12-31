# Upgrade, backup, and rollback

The standard beta.5 bundle supports **fresh installation only**. It contains
one extension SQL file. Earlier development databases need a fresh database,
fresh mirrors and a rehearsed reader cutover. Keep the original database,
matching programs and required objects available through rollback. Follow
[managed setup and cutover](managed-direct.md) or the
[journaled setup](local-iceberg.md#setup). Rehearse restoration before moving
readers. The current package includes credential scope in the fresh SQL file.
Assign every non-superuser journal login with `lake_journal_worker` as described
in [worker grants](worker-runtime-grants.md#reassign-or-revoke-a-journaled-worker).

## Rebuild from a recovered application database

Use this path when the application tables are authoritative and the
replication state belongs to a different installation. Select the recovery
point with the application owner. A mirror can lag the application backup.
Changes missing from that backup need separate recovery before cutover.

1. Preserve the original database, slots, mirror and object files. Keep
   inherited subscriptions disabled. If inspecting an older snapshot, use
   a separate read-only attachment and retain the objects it references.
2. Restore the application schema and data to a fresh database. Exclude
   the old extension state, slot bindings and writable mirror definitions.
   Have the provider install the current extension and its prerequisites.
3. Create a new publication and dedicated target schema. Provision the
   worker and register a new subscription with a distinct slot name.
   Follow the [managed direct procedure](managed-direct.md) for the default
   local path or the [journaled procedure](local-iceberg.md#setup) for
   explicit journaled publication. Allow a complete initial copy.
4. Verify exact source and target rows at a quiet boundary, ownership of
   the new slot and checkpoint progress after a controlled source change.
   Reapply reader grants and [rehearse reader cutover and rollback](managed-direct.md#switch-application-readers-and-roll-back)
   before retiring any original resources.

For a cross-database cutover, change the database endpoint for new reader
connections and drain existing physical sessions. A prepared statement in a
pooled connection continues reading its original database. On a fresh
connection verify `current_database()`, `current_user`, `current_schema()`
and the resolved mirror before routing traffic. Use a dedicated read-only
login with SELECT on the mirror and USAGE on its schema. At the same quiet
boundary, rehearse switching back with another fresh connection. Once writes
diverge, establish a new consistent boundary before attempting rollback.
See the [reader session rehearsal](../qualification/m4-development.md#active-revocation-and-reader-routing).

The [fresh rebuild rehearsal](../qualification/m4-development.md#fresh-rebuild-and-administrator-revocation)
used a journaled mirror, a separate application heap backup and an isolated
target in the same PostgreSQL cluster. It did not redirect application traffic.

## Rehearse a provider-managed development update

The [separate development archive](../../deploy/install/README.md#rehearse-the-beta4-development-upgrade)
contains one optional beta.4 to beta.5 update. Use it only on disposable
copies. It requires a provider-owned extension and control schema, no
customer CREATE on that schema and no schema-specific default privileges
for the updating role. The provider runs the update. A customer administrator
can continue managing subscriptions under the ordinary runtime grants.

For an offline heap rehearsal, set `LAKE_MANAGED_NATIVE_ARCHIVE` to the
development archive with its adjacent checksum and `PUSH_PG_LAKE_IMAGE`
to the local PostgreSQL 18 fixture. Run `make test-packaged-development-upgrade`.
For the populated journaled mirror, also set
`PUSH_STORAGE_IMAGE` and `PUSH_STORAGE_INIT_IMAGE` to the pinned MinIO and
client images in the [fixture evidence](../evidence/2026-12-31-m4-packaged-upgrade.json). Run
`make test-packaged-iceberg-upgrade`. Both use generated beta.4 SQL and
the current library. See the [local results](../qualification/m4-development.md#packaged-development-update-and-read-only-iceberg-restore).

The Iceberg rehearsal records the metadata location while stopped and
excludes the writable foreign table from the dump. In a separate database
it restores pre-data, attaches that exact snapshot read-only under the
original qualified name, reapplies reader access and restores data and
post-data. Retain all referenced metadata and data files throughout.
The clone stays stopped. This procedure allows inspection of retained
data only. It does not recover missing objects or authorize a worker to
publish to the original mirror.

## Remove the extension safely

Keep PostgreSQL, the launcher and storage available until cleanup finishes.
On a provider-managed installation, coordinate removal with the provider.
The current package requires provider installation and removal.

1. Inventory subscriptions and their source slots. Confirm readers have moved
   or will deliberately keep reading a static mirror. Preserve any recovery
   records and backups you need before removing the control tables.
2. Disable subscriptions and wait for their workers to stop. Drop each
   subscription using its authorized login. Verify that its slot is absent
   on the source. Clear SQL-managed worker credentials before retiring logins.
   See the [administrator procedure](managed-direct.md#database-administrator-workflow).
3. Have the provider check for remaining work in the affected database.
   These queries require access to private control tables.

~~~sql
SELECT count(*) AS subscriptions FROM lake_replication.subscriptions;
SELECT count(*) AS pending_slots FROM lake_replication.pending_cleanup;
SELECT count(*) AS pending_spill_cleanups
FROM lake_replication.native_spill_generations WHERE cleanup_pending;
~~~

4. Wait for all counts to reach zero. Keep the launcher running while it
   retries spill cleanup. If work remains, investigate the source connection,
   slot ownership and spill storage before proceeding. Never delete queue
   rows to force removal.
5. The extension owner can then run `DROP EXTENSION lake_replication`.
   Verify retained mirrors and shared roles before considering separate
   cleanup. Check every database before uninstalling server binaries.

With the current library loaded, PostgreSQL rejects removal with SQLSTATE
`55000` while registrations or cleanup work remain. This includes stopped
subscriptions. Avoid `CASCADE` and `DROP OWNED` for routine removal because
they can also delete unrelated objects. The guard covers extension member
deletion. Database deletion and removal of program files are separate
operations. See the [local rehearsal](../qualification/m4-development.md#extension-removal-and-upgrade-rehearsal).

## Verify a coordinated cold restore

The current archive includes `check-cold-restore.py` for offline PostgreSQL 18
and local object-store trees. Stop writers and both services, confirm PostgreSQL
shut down cleanly, and keep the trees offline and read-only while scanning them.
Capture a manifest with the independently verified bundle SHA-256 and retain it
in trusted storage outside both trees. Before starting either restored service,
verify both restored trees and the selected archive digest against that manifest.
Start the services only after verification returns exit zero with `matched`.
Verify slot history, publication receipts and mirror data before enabling workers.
Follow the [packaged checker procedure](../../deploy/install/README.md#verify-a-cold-restore).

For a development rehearsal on disposable local volumes, see the
[coordinated cold restore fixture](../qualification/m4-development.md#coordinated-cold-restore).
It exercises both publication modes on a single host. Verify independent
backup retention and recovery on the intended infrastructure before relying
on a production recovery plan.

## Historical development procedures

The upgrade and binary refresh instructions below describe earlier archives
with development update scripts or source-generated extension SQL. They do
not apply to the current fresh-install distribution. Keep that distinction
when using the historical backup and recovery evidence.

## Before upgrading

The explicit-worker-login change requires every launcher-managed subscription
to select a protected credential file containing a non-empty
`LAKE_DESTINATION_USER`. Configure it through `lake_replication.credential_file`
or the subscription's `lake_credential_file` before replacing worker binaries.
Passwordless local authentication still requires the username; omit the password
when it is not needed. Missing/blank identities fail before connection or child
startup. The launcher no longer supplies the legacy `postgres` login. Use the
stopped-subscription/binary replacement procedure below. No new SQL migration
is required for this change, and no additional privileges are granted.

For a fresh non-superuser destination login, provision the dedicated schema and
apply the archive's `WORKER_GRANTS.sql` as the extension installer. After a SQL
upgrade that changes runtime objects, reapply the matching recipe before
enabling subscriptions and requalify its permissions. The script is additive;
it does not remove older excess privileges. Read `WORKER_GRANTS.md` in the
archive or the [runtime grant guide](https://github.com/proddata/lake_replication/blob/main/docs/guides/worker-runtime-grants.md) for the scope.

The credential-scope migration `0037_worker_credential_scope.sql` applies to
fresh installs and the beta.4-to-beta.5 development SQL upgrade. After this SQL
upgrade, assign the configured non-superuser destination login to each stopped
journaled subscription before enabling it. Follow the [worker assignment procedure](worker-runtime-grants.md#reassign-or-revoke-a-journaled-worker).

The update-key filter is migration `0030_update_key_filter.sql`. Fresh beta.5
installs and the beta.4-to-beta.5 upgrade include it. It replaces the existing
update function without changing its signature or the 500-row/4-MiB run limits.

For an earlier, unpublished beta.5 development database, `ALTER EXTENSION UPDATE`
does not rerun same-version SQL. After taking the coordinated backup and
stopping subscriptions as described below, apply the matching archive's refresh
from its unpacked directory:

```sh
psql -X -v ON_ERROR_STOP=1 --dbname analytics \
  --file DEVELOPMENT_UPDATES/0030_update_key_filter.sql
```

The refresh is transactional and preserves the function's existing grants and
extension membership. Replacing binaries alone does not install this SQL change.

The source TLS policy change adds migration `0029_source_tls_policy.sql` and
requires matching extension SQL, shared library, and workers. The beta.4-to-beta.5
upgrade includes it. For an earlier beta.5 development database, stop the
subscriptions, take the coordinated backup, and replace the matching binaries
with PostgreSQL stopped as described below. Before enabling subscriptions, run
the unpacked new archive's refresh as the extension installer:

```sh
psql -X -v ON_ERROR_STOP=1 --dbname analytics \
  --file DEVELOPMENT_UPDATES/0029_source_tls_policy.sql
```

The packaged script has its library path expanded, refuses enabled
subscriptions, and transactionally adds the restricted helper to the existing
extension. Same-version `ALTER EXTENSION UPDATE` does not apply this SQL change.
Replacing binaries alone fails closed because the new workers require
`source_tls_settings(bigint)`.

Before enabling a subscription, replace legacy remote `CONNECTION` strings that
lack an explicit absolute `sslrootcert` path using `ALTER SUBSCRIPTION ...
CONNECTION`. Managed source TLS settings now come exclusively from `CONNECTION`;
credential-file and environment source TLS overrides no longer apply. Explicit
`sslmode=disable` is retained for disposable plaintext labs. Cleanup revalidates
legacy stored connections and leaves the source slot behind if it cannot
authenticate the source securely; remove such slots through a separately
verified source session after checking their ownership and use.

Keep the previous archive and its checksum. Record the installed versions:

```sql
SELECT extname, extversion
FROM pg_extension
WHERE extname = 'lake_replication'
ORDER BY extname;

SELECT subscription_name, health_state, source_lag_bytes,
       journal_lag_bytes, last_error
FROM lake_replication.subscription_status;
```

Disable each managed subscription and wait until its health state is
`stopped`:

```sql
ALTER SUBSCRIPTION orders_to_lake DISABLE;
```

With replication quiesced, take a coordinated backup of:

- the destination PostgreSQL cluster, including roles and configuration;
- the complete object-store prefix used by pg_lake, with versioning or an
  immutable snapshot; and
- the credential file, CA files, previous release archive, and PostgreSQL
  configuration through the host's secret/configuration backup system.

The PostgreSQL catalog and object-store snapshot are one recovery unit. A
database-only backup can reference Iceberg metadata or data files that are
missing from an independently restored object store. The `beta.1` extensions
register their durable tables with `pg_dump`, but a physical backup plus an
object-store snapshot remains the recommended beta recovery mechanism.

Restore with the matching extension archive/version first, then perform any
version upgrade. PostgreSQL dumps recreate extensions using their installed
default version; restoring an older table-layout dump directly against beta.5
is not supported. For a rehearsed logical restore, use a custom-format archive and restore into
an empty database in three phases as a PostgreSQL superuser: `pre-data`, `data`
with `--disable-triggers`, then `post-data`. (`--disable-triggers` only applies
to a data-only restore.) Subscription inserts normally initialize maintenance
rows through a trigger; disabling triggers during the data phase prevents
those defaults from colliding with the retained policy and status rows in the
archive. Validate the result against the matching object-store snapshot before
use.

Beta.5 introduces split checkpoints and chunk staging. Stop every managed
subscription before SQL upgrade. The migration preserves existing staged rows
and ordinary owner-issued grants, but refuses custom runtime-table ownership,
RLS, triggers, dependent user views/functions and non-owner grant chains. See
[migration contracts and qualification](https://github.com/proddata/lake_replication/blob/main/docs/qualification/checkpoint-chunk-migration-results.md)
for the writable logical interfaces and restrictions. Rehearse customizations
separately before attempting the upgrade.

The disabled triggers also skip journal target ownership records. In the
current development build, after post-data, leave the launcher offline and
every subscription stopped. For a journal-only database, have the provider
run these statements with ordinary triggers enabled at READ COMMITTED.
The first call rebuilds missing claims from restored local relation identities,
refuses conflicting mappings and returns zero on a second pass. It does
not rebind a destination or authorize reuse of the original source slot.
Keep workers disabled until destination identity, slot continuity and
object-store consistency have been verified.

```sql
SELECT lake_replication.rebuild_restored_journal_claims();
```

Then validate the restored runtime state.

```sql
SELECT lake_replication.validate_runtime_state();
```

The paired checkpoint foreign keys require the disabled-trigger data pass above.
Keep both PostgreSQL and object-store backups; SQL downgrade is not supplied.

## Historical upgrade to beta.5

1. Verify the new archive checksum and unpack it.
2. Stop PostgreSQL. Run the new bundle's `install.sh` as root; it replaces the
   program files but does not alter database objects.
3. Ensure `pg_extension_base` remains in `shared_preload_libraries`, then start
   PostgreSQL while subscriptions remain disabled. Retained explicit
   `lake_replication` preload entries and `lake_replication.database_name` are
   accepted for handoff compatibility; the new binary never registers the old
   static launcher. They can be removed in a later configuration cleanup.
4. Verify this is the original destination cluster/database, not a template copy,
   restore or physical takeover. Record its system identifier and database OID:

```sql
SELECT system_identifier FROM pg_control_system();
SELECT oid, datname FROM pg_database WHERE datname=current_database();
```

Legacy beta.1 rows do not record an origin, so the upgrade cannot establish that
provenance automatically. Existing bindings require explicit verified adoption.
Copies require a rebuild. Beta.2 bindings already record their origin and do
not need the legacy adoption setting. Upgrade each installed destination database
separately:

```sql
BEGIN;
SET LOCAL lake_replication.allow_legacy_binding_upgrade = on;
ALTER EXTENSION lake_replication UPDATE TO '0.1.0-beta.5';
COMMIT;
```

5. Confirm the versions and query `lake_replication.subscription_status`.
6. Enable one subscription, verify that lag returns to its normal range and
   new source changes reach Iceberg, then enable the remaining subscriptions.

The upgrade is forward-only and preserves checkpoints, completed copies, stored
credentials and source slots. The explicit beta.1-to-beta.2 path adds empty-commit
handling and the per-database base-worker registration. The preserved development
`0.1.0`-to-beta.2 path is also included. Earlier versions then chain through the
new beta.2-to-beta.3 migration, which adds one bulk permit and four streaming
transaction slots. Inspect `lake_replication.bulk_admission` and
`lake_replication.stream_admission` for current holders and waiters. Keep every
installed database drained until all SQL upgrades finish. The admission migration
rejects enabled subscriptions. The beta.3-to-beta.4 step adds a separate staging
permit, managed generation fencing, and journal count/byte policies while
preserving the existing checkpoint and data. An empty installation does not need the
adoption setting. SQL upgrade fails if subscriptions are enabled or old launcher/
wrapper processes are present. Do not replace loaded libraries or workers online.

After SQL upgrade, verify exactly one registration for this extension/database in
`extension_base.list_base_workers()` and no legacy `lake_replication launcher`
backend. Subscriptions remain stopped until explicitly enabled. The base-worker
entry point cannot be called from ordinary SQL (`internal -> internal`). Its
shutdown stops and reaps subscription wrappers and their Rust descendants.

Each new native subscription records the local system identifier/database OID.
Copied metadata or database renames are fenced rather than implicitly rebound;
cloned DROP cannot delete the original source slot. These local origin checks
are not a distributed lease or authorization for physical takeover.

## Rollback

There is intentionally no SQL downgrade script. Running old workers against a
newer control schema, or manually changing `pg_extension.extversion`, is not a
supported rollback.

If the failure occurs before `ALTER EXTENSION`, stop PostgreSQL,
reinstall the previous archive, restore the previous configuration, and start
PostgreSQL. The database schema has not changed.

After the extension upgrade, prefer fixing forward. If rollback is required:

1. Stop all application and replication writes.
2. Stop PostgreSQL.
3. Restore the pre-upgrade PostgreSQL backup and its matching object-store
   snapshot as one unit.
4. Restore the previous credential/configuration state and reinstall the
   previous checked archive.
5. Start PostgreSQL, verify extension versions and subscriptions, then resume
   one subscription at a time.

Do not delete a source replication slot during a failed upgrade. Preserving
the slot retains the WAL needed to catch up after recovery. If a slot was lost
or its confirmed position is ahead of the restored checkpoint, leave the
subscription stopped and follow the rebuild procedure instead of forcing the
checkpoint forward.

## Rehearsal command and evidence boundary

Run the artifact-only recovery probe on disposable Docker volumes, with the
candidate and earlier archive checksums adjacent:

```sh
QUALIFICATION_ARCHIVE=/path/to/candidate.tar.gz \
  python3 tests/qualification/recovery.py --old-archive /path/to/earlier.tar.gz
```

It disables and drains subscriptions, stops PostgreSQL/engine/storage, and saves
physical PostgreSQL data, the matching object-store volume and credential files.
It commits the candidate SQL upgrade, then restores both the old data/schema and
its exact original binary image. Engine containers are recreated to clear caches.
The source cluster is not restored or modified by the restore operation. The
probe checks retained local identity, all frontiers, exact Iceberg data and
credential bytes, followed by safe catch-up of inserts, updates and deletes.

A second restoration deliberately uses the older backup after the original
source slot has advanced. That restore must refuse continuity, leave checkpoint
and data unchanged, and require an explicit destination rebuild. The rehearsal
retains the backup, drops the obsolete subscription/slot and disposable target,
creates a fresh subscription/snapshot, and verifies live replication afterward.
For an operator rebuild, inventory every affected target and preserve the
coordinated backup before removing destination tables. Never force an old
checkpoint forward to match an advanced source slot.

The local patched beta.5 archive passes 24 same-version recovery checks and
30 committed beta.2-to-beta.5 upgrade/physical-rollback checks. The fresh native
workflow repeats the cross-version drill on both architectures. Earlier full
native lifecycle/child-crash/receiver/admission/upgrade lanes pass at `14dc705`.
See [local release-gate evidence](https://github.com/proddata/lake_replication/blob/main/docs/evidence/2026-11-01-beta5-local-release-gates.json)
and [full native evidence](https://github.com/proddata/lake_replication/blob/main/docs/evidence/2026-11-01-beta5-full-native-results.json).

These are rehearsals on one original destination identity with controlled writes
and source-slot retention. SQL downgrade, online handoff, distributed fencing
and automatic physical takeover remain unsupported. Private backup contents are
excluded from uploaded CI artifacts; backup hashes and verification results are
retained.
