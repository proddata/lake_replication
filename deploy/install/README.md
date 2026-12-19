# Binary installation bundle

This directory builds the artifact installed next to an existing PostgreSQL 18
and pg_lake installation. It does not contain PostgreSQL, pg_lake, MinIO, or the
laboratory crash patch.

The beta's concurrent-copy latency qualification uses the supported
[pg_lake prerequisite patchset](https://github.com/proddata/lake_replication/tree/main/deploy/pg_lake).
Its source, manifest and offline instructions are shipped under
`PG_LAKE_PREREQUISITE/` in the archive. Build or install that
prerequisite separately before deploying the release archive. The worker bundle
does not patch pg_lake or enforce its revision during installation. Record the
patchset marker and both library checksums with the deployment; an upstream
commit alone does not identify the qualified runtime.

Build the native-platform bundle with:

```sh
make install-bundle
```

The output is a reproducible `dist/lake_replication-VERSION.tar.gz` plus
its checksum and an unpacked copy for inspection. On the destination host,
unpack it and run `install.sh` as a user allowed to write PostgreSQL's extension
directories and `/usr/local/bin`. The installer verifies every bundled file
against `SHA256SUMS` before copying anything.

The installer refuses PostgreSQL versions other than 18, an installation where
`pg_lake.control` is absent, and an artifact built for a different CPU
architecture. `DESTDIR` is supported for package construction and filesystem
tests. `PG_CONFIG` can select a specific PostgreSQL installation.

Build the experimental native direct executables alongside the standard workers
with `INCLUDE_NATIVE_DIRECT=1 make install-bundle`. This opt-in bundle defaults
to `dist/native-direct/` and includes `lake-replication-direct` and
`lake-replication-direct-init`. These binaries require explicit runtime opt-in
and separately provisioned experimental SQL state.

The bundle installs:

- the receiver, publisher, initial-sync, and supervisor executables;
- the `lake_replication` SQL extension and shared library.

Source credentials for launcher-managed subscriptions can be supplied in the
standard `CREATE SUBSCRIPTION ... CONNECTION` string. They are stored in an
extension-owned table with row-level security, so `pg_read_all_data` alone
cannot read them. Grant `lake_replication_worker` only to the login used by
workers. The extension installer, superusers, backups, and SQL statement logs
remain trusted; stronger at-rest secrecy requires a key outside the database.

For launcher-managed destination authentication, set
`lake_replication.credential_file` to an absolute path owned by the
PostgreSQL operating-system user with mode `0600`, or select an absolute path
per subscription with `WITH (lake_credential_file = '/path/to/file')`.
Supported `KEY=value`
entries are the source/destination user, password, TLS mode, root certificate,
and optional TLS server name variables documented in the main README. Symlinks,
group/other permissions, duplicate keys, unknown keys, and files larger than
64 KiB are rejected before a network connection is attempted.

The file must contain a non-empty `LAKE_DESTINATION_USER`, even for passwordless
local authentication. Missing or blank identities stop managed workers before
database connection or child startup; the launcher no longer supplies
`LAKE_USER=postgres`. This selects a login without granting it privileges.
For a fresh non-superuser runtime login and dedicated destination schema, apply
the shipped `WORKER_GRANTS.sql` as the extension installer:

```sh
psql -X -v ON_ERROR_STOP=1 --dbname analytics \
  -v worker_login=lake_worker -v destination_schema=replicated_data \
  --file WORKER_GRANTS.sql
```

Create the login/schema first. The recipe grants named runtime objects and
pg_lake write capabilities without administrator membership. Worker-created
destination tables are owned by that login for schema evolution. The profile is
trusted across replication subscriptions and storage; per-subscription and
object-store isolation remain separate. Standalone CLI workers retain their
legacy login fallback. See the shipped `WORKER_GRANTS.md` for setup and scope.

Managed source TLS mode, CA path, and verification hostname come from the
subscription's `CONNECTION` string and override file/environment source TLS
settings. Remote sources default to `verify-full` and require an explicit
absolute `sslrootcert` file path. Only `verify-full` and explicit `disable` are
accepted; use the latter only in disposable plaintext labs. Loopback sources
default to `disable`. Discovery, managed workers, and cleanup share this policy.

Rotate a source password using `ALTER SUBSCRIPTION name CONNECTION '...'`,
preferably while the subscription is disabled. After atomically rotating a
file, run `ALTER SUBSCRIPTION name SET
(lake_credential_file = '/path/to/file')`. The launcher gracefully replaces
only that subscription's supervisor, which reloads the file; PostgreSQL does
not need to restart.

It does not edit `postgresql.conf`, restart PostgreSQL, create extensions in a
database, or remove data. Those remain explicit operator actions.

For an existing installation, disable subscriptions and take the coordinated
PostgreSQL/object-store backup described in the bundled `UPGRADE.md` before
replacing files. After installing this bundle, upgrade the database objects
with:

```sql
BEGIN;
-- For beta.1/baseline bindings, only after verifying the original destination:
SET LOCAL lake_replication.allow_legacy_binding_upgrade = on;
ALTER EXTENSION lake_replication UPDATE TO '0.1.0-beta.5';
COMMIT;
```

Beta.2 bindings already record their origin and do not need the legacy adoption
setting. The beta.3 migration adds one bulk permit and four streaming slots while
preserving checkpoints and completed copies. Keep all installed databases drained
until their SQL upgrades finish; enabled subscriptions are rejected by the
admission migration. Inspect `lake_replication.bulk_admission` and
`lake_replication.stream_admission` for holders and waiters. Beta.4 adds a separate
initial-copy staging permit, managed worker fencing, and default journal budgets
of eight committed unpublished transactions and 64 MiB of normalized payload
per subscription. Beta.5 splits checkpoint ingress/publication and stores new
staging appends as chunks while retaining writable logical row interfaces and
old staged rows. It adds four instance-wide initial-copy session leases before
source snapshots and a default 40 ms post-commit chunk pause. Inspect
`lake_replication.initial_copy_admission` and configure the superuser setting
`lake_replication.initial_copy_pause_ms` before restarting affected copies.
These limits do not bound total CPU or RSS. Read `UPGRADE.md` for customization
restrictions, matching-version logical restore, and the required
`lake_replication.validate_runtime_state()` check before resuming restored work.

The archive includes `Cargo.lock` and `THIRD-PARTY-LICENSES/inventory.json`, with
the published license/notice files for the locked native Rust dependency graph.
Build dependencies are included conservatively. Notice files are verified
against crate archives whose checksums match Cargo.lock. Keep these notices
with redistributed worker binaries. PostgreSQL, pg_lake and host shared
libraries are separately installed dependencies.

## Removal

Disable or drop managed subscriptions, then drop `lake_replication` in every
installed database. Remove any explicit `lake_replication` preload entry and
stop PostgreSQL before removing its shared library. Keep `pg_extension_base`
preloaded for pg_lake and other extensions that use it. From the unpacked bundle, run:

```sh
sudo ./uninstall.sh
```

The uninstaller removes only the four executables and the extension program,
control, and SQL files. It intentionally preserves PostgreSQL configuration,
roles, extension objects, replication slots, Iceberg tables, object-storage
data, credentials, and logs. Use `DROP EXTENSION` separately only when database
objects should also be deleted. Reinstalling the same archive restores the
program files.

## Release artifacts

For an earlier beta.5 development database, the source TLS policy refresh is
shipped as `DEVELOPMENT_UPDATES/0029_source_tls_policy.sql`. Follow `UPGRADE.md`
to stop subscriptions, back up, and replace binaries with PostgreSQL stopped;
then apply that script before enabling subscriptions. Same-version
`ALTER EXTENSION UPDATE` does not install the new helper. The refresh refuses
enabled subscriptions and records the helper as an extension member.

The current beta.5 JSONB, INSERT-grouping, DELETE and UPDATE functions are
included in fresh installation and the beta.4-to-beta.5 SQL upgrade. For an earlier unpublished beta.5 development
database, stop subscriptions and follow the coordinated backup procedure in
`UPGRADE.md`, then run the matching unpacked archive's transactional refresh:

```sh
psql -X -v ON_ERROR_STOP=1 --dbname analytics \
  --file DEVELOPMENT_UPDATES/current_beta5.sql
```

Same-version `ALTER EXTENSION UPDATE` does not rerun changed SQL; installing
new binaries alone does not enable this optimization. The refresh preserves
existing function signatures, privileges and extension membership. It applies
migrations 0030–0034 transactionally, refuses running subscriptions, registers
the native INSERT guard when needed, and can be reapplied. The earlier
`0030_update_key_filter.sql` remains a historical single-migration artifact and
does not bring an older development database to current beta.5.

Build both supported Linux architectures with Docker Buildx and QEMU:

```sh
make install-bundles
```

This produces architecture-qualified archives and checksum files under
`dist/release/` for `linux-amd64` and `linux-arm64`. A release build refuses a
dirty source tree so its recorded revision is unambiguous. For a local test of
uncommitted packaging changes, opt in explicitly with
`ALLOW_DIRTY=1 make install-bundles`.

Pushing a version tag such as `v0.1.0-beta.5` runs the release workflow. The tag must
match the worker and SQL-extension versions. The workflow builds both bundles,
audits those exact archives with checksum-pinned Syft and Grype, verifies
provenance, notices and native-dependency SBOM coverage, and rejects high/critical
vulnerability findings before signing. It publishes each audit's SPDX JSON SBOM
and creates aggregate SHA-256 checksums,
keylessly signs every archive, SBOM, and checksum manifest with Sigstore
Cosign, and publishes them in a GitHub release. All third-party workflow
actions are pinned to immutable commit SHAs. Audit evidence is retained as a
workflow artifact even on failure. Follow the
[independent verification procedure](https://github.com/proddata/lake_replication/blob/main/docs/guides/release-verification.md) after
publication; a signed download and native installation are separate release
checks. The [draft release notes](https://github.com/proddata/lake_replication/blob/main/docs/qualification/beta5-release-notes.md) remain
preparation until every required gate passes.

The bundle and GitHub release both include `COMPATIBILITY.md`. It distinguishes
the supported beta target from the exact configuration already validated; in
particular, the recorded pg_lake commit is evidence, not an exact-revision
installation gate.
