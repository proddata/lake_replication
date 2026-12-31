# Binary installation bundle

Build a fresh Linux bundle from a clean checkout with `make install-bundle`. The
archive and checksum appear under `dist/`. Use `make install-bundles` for the two
Linux architecture archives. The build records its source revision and verifies
architecture and version at install time.

The archive supplies the PostgreSQL extension, supervisor, direct bootstrap
and CDC workers, and the journal receiver, publisher and copy worker. It assumes
PostgreSQL 18, pg_lake, pgduck and object storage are separately provisioned.
Build the pinned pg_lake prerequisite in `PG_LAKE_PREREQUISITE/` and verify the
runtime marker and installed libraries before using the managed direct reader
profile.

Unpack the archive and run `./install.sh` as the PostgreSQL installation owner.
It verifies the file checksums and PostgreSQL and CPU architecture before
copying the program files. Use `PG_CONFIG` to select a specific installation.
It leaves database objects and server configuration under operator control.
Install the PostgreSQL `dblink` and `btree_gist` components first. The standard
installer refuses conflicting lake_replication version scripts or secondary
control files before copying binaries. Use a clean installation prefix if
older databases still need those files. Reinstalling the same file names
does not migrate an existing database or verify its schema.

For a patched managed direct installation, use `./install.sh --verify-profile default`
or `./install.sh --verify-profile ordered-projection` with Python 3 installed.
This checks the selected manifest, patch, upstream revision, PostgreSQL build
string and both installed library hashes before copying any files. With
`DESTDIR`, it checks the host selected by `PG_CONFIG`. Plain `./install.sh`
continues to support staging without a runtime marker. The profile check
does not install the prerequisite or set database roles.

For a fresh development database with stock pg_lake 3.6, use
`./install.sh --verify-profile stock`. This rejects a patchset marker and checks
the control files, libraries and installation SQL for seven modules. Verify
build provenance separately. Follow the stock reader steps in `MANAGED_DIRECT.md`
before allowing mirror queries.

Follow the bundled `MANAGED_DIRECT.md` for fresh local subscriptions and
`NATIVE_PRESSURE.md` for admission, monitoring and rebuild. Use explicit
`lake_publication_mode='journaled'` for journaled capture, including remote
sources, and follow `WORKER_GRANTS.md` for its worker setup. The package has one
fresh installation SQL entry point. Pre-release development schemas require
fresh installation and mirror bootstrap.

## Check SQL-managed native administration

After the provider installs the extension in the application database, connect
directly as the intended non-superuser administrator. Use the same connection
settings you plan to use for administrative SQL. For example, with a libpq
service named `application_admin` for the `avnadmin` login:

```sh
PGSERVICE=application_admin psql -X -f MANAGED_ADMIN_CHECK.sql \
  -v source_login=orders_source
```

The check reads catalogs and reports named prerequisites with an action for
each `fail`, `warning` or `unverified` result. It checks CREATEROLE for the new-worker
workflow. Add `-v worker_login=orders_worker` to check an existing worker's
attributes and the administrator's direct ADMIN OPTION instead. If the
publication and mirror schema already exist, pass both
`-v publication=orders_pub` and `-v destination_schema=orders_mirror` to
check their ownership, the publication definition and the supplied logins'
source-table access. The check can run before those objects are prepared.

For a capacity check, add `-v required_slots=2 -v required_senders=2`
and adjust both numbers to the additional peak demand. Include the
persistent slot and the temporary snapshot exporter for a fresh resumable
copy. Each count must be positive. An omitted count leaves that check
unverified. The check samples cluster-wide slot and sender use, including
other databases. It reserves no resources. Confirm worker capacity with
the provider separately.

Supply only object names and counts as script variables. The script runs read-only
and uses no replication credentials. Exit zero means all evaluated SQL
prerequisites passed. Exit 3 identifies a failed SQL check or script error.
A `slot_wal_retention` warning means `max_slot_wal_keep_size = -1`.
The warning leaves the exit code unchanged. Confirm disk protection and
response procedures with the provider. See the bundled `NATIVE_PRESSURE.md`.
Review `unverified` rows with the provider. Confirm IPv4 loopback SCRAM,
worker execution, the pg_lake runtime, pgduck and storage with a disposable
subscription lifecycle before using application data. Hosted Aiven operation
still requires provider confirmation and qualification. See the delegated
administration section of the bundled `MANAGED_DIRECT.md` for setup.

## Rehearse the beta.4 development upgrade

Run `LAKE_DEVELOPMENT_UPGRADE=1 make install-bundle` to build
`dist/lake_replication-0.1.0-beta.5-development-upgrade.tar.gz` and its SHA-256
file. The development archive adds the single beta.4 to beta.5 update. Rehearse
on disposable data with the provider-controlled beta.4 extension and its
original database binding.

1. Record the destination database identity. Stop all subscriptions in every
   database that uses the installation. Stop PostgreSQL and retain coordinated
   backups of PostgreSQL and the object store, plus the old archive and its
   runtime configuration.
2. Verify the development archive's SHA-256 digest, unpack it and run
   `./install.sh --enable-development-upgrade` as the installation owner.
   Add `--verify-profile` with the appropriate pg_lake profile name if using
   profile verification. The installer copies files for the selected
   `PG_CONFIG` installation. Database changes require the separate SQL step.
3. Start PostgreSQL for maintenance with `pg_extension_base` preloaded. Keep
   subscriptions stopped and application connections out. In each original
   beta.4 database, connect as a provider superuser and run:

   ```sql
   ALTER EXTENSION lake_replication UPDATE TO '0.1.0-beta.5';
   SELECT lake_replication.validate_runtime_state();
   ```

4. Verify journal checkpoints, retained rows, table ownership and worker
   grants. Bind each required journal worker and apply the matching grants
   from `WORKER_GRANTS.md` before testing replication with one subscription.

For rollback after a committed update, restore the matching PostgreSQL and
object-store backups with the previous binaries and configuration. Retain the
source slots during the rehearsal.

For automated monitoring, run `python3 check-native.py --expect orders_to_iceberg`
with the destination libpq environment and `psql` on PATH. See
`NATIVE_PRESSURE.md` for exit codes, disk floors and WAL sizing.

Run `psql -X -x --file JOURNAL_RETENTION.sql` as a DBA in the journaled
destination database to inspect pending and cleanup-eligible records.
Add `-v subscription_id=7` to restrict the report to one subscription.
The query reads metadata and counts across staging tables. Plan for scan
costs on large journals.

The installer supports `DESTDIR` for packaging and tests. The bundled
`uninstall.sh` removes program files. Stop and drop subscriptions through the
normal lifecycle before removing binaries from a server. Mirror tables,
credentials, configuration and stored data have their own lifecycle.

## Verify a cold restore

Use `check-cold-restore.py` with Python 3 for a PostgreSQL 18 data directory
and a complete local object-store tree on the same host. Stop writers,
subscriptions and both services first. Confirm a clean shutdown with
`pg_controldata` and keep both trees offline and read-only throughout the
scan. This check reads every regular file and includes relative names, modes,
numeric ownership and empty directories. External tablespaces, symlinked WAL
and special files are unsupported.

Set `BUNDLE_SHA256` to the independently verified SHA-256 of the installation
archive. Capture the manifest outside both trees and retain it with the
matching backup in trusted storage. Require a successful capture before
using the manifest.

```sh
python3 check-cold-restore.py capture --database "$PGDATA" --objects "$STORE" \
  --archive-sha256 "$BUNDLE_SHA256" > "$BACKUP/cold-manifest.json"
```

Before starting either restored service, verify the restored trees using
the digest of the archive selected for recovery.

```sh
python3 check-cold-restore.py verify --database "$RESTORED_PGDATA" \
  --objects "$RESTORED_STORE" --archive-sha256 "$BUNDLE_SHA256" \
  < "$BACKUP/cold-manifest.json"
```

Proceed only on exit zero and a `matched` result. Exit 2 reports mismatched
components or invalid arguments. Exit 3 means verification was unavailable.
Keep services offline on failure and recover the matching pair. The tool
compares bytes with the supplied manifest. It cannot authenticate the
manifest, prove the original snapshot was consistent or stop a service.
After startup, verify slot history, publication receipts and mirror data
before enabling workers.
