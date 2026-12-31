# Managed PostgreSQL ownership review

The proposed first deployment is a fresh Aiven PostgreSQL 18 database with
application heaps and Iceberg mirrors on the same instance. The provider
installs the stock extension and prerequisites, supplies the server binaries,
and retains superuser ownership of the extension, control schema, privileged
functions and event triggers. Keep the stock PostgreSQL extension defaults
`superuser = true` and `trusted = false`. The `avnadmin` login operates
subscriptions through the granted SQL API. Customer installation and the
role-scoped trusted control file are outside this deployment scope.
[Stock control](../../extensions/lake_replication/lake_replication.control) ·
[Managed administrator procedure](../guides/managed-direct.md#database-administrator-workflow)

## Ownership and grants

| Identity | Ownership and access |
| --- | --- |
| Provider | Owns the extension and privileged implementation. Installs the prerequisites, registers and preloads the launcher, manages its host execution and controls grants on the shared replication groups. |
| `avnadmin` | Connects directly with effective `lake_replication_admin`, database `CREATE`, and direct `ADMIN OPTION` on its dedicated worker. `CREATEROLE` is needed to create the worker if the provider has not provisioned it. Owns the publication, application tables and dedicated destination schema. Uses the credential and lifecycle APIs. |
| Dedicated native worker | Has `LOGIN`, database `CONNECT`, source schema `USAGE` and source table `SELECT`. The native preparation API grants the data-plane permissions for the assigned worker and mirror schema. The worker has no role memberships, `SUPERUSER`, `REPLICATION`, `CREATEDB`, `CREATEROLE` or `BYPASSRLS`. |
| Dedicated source login | Provider-provisioned non-superuser `REPLICATION LOGIN` with database `CONNECT`, publication source access, and execution rights on the two PostgreSQL control functions used to check source identity. `REPLICATION` is a PostgreSQL role attribute with cluster-wide scope. |

The packaged preflight pins the installation search path and heap storage,
checks prerequisite owners and the launcher registration function, rejects
unprivileged `CREATE` grants on privileged dependency schemas, and checks the
creator's global default ACLs. The shared-role guard validates the attributes,
parents and membership grantors of all three replication groups. The package
creates the protected `lake_replication` schema as part of installation.
The installed administrator fixture verifies fixed `SECURITY DEFINER` search
paths with `pg_temp` last, absence of `PUBLIC` execution for those routines in
the control schema, denial of direct credential table reads, and denial of
credential registration without direct worker `ADMIN OPTION`.
[Install preflight](../../extensions/lake_replication/package-install-preflight.sql) ·
[Shared-role preflight](../../extensions/lake_replication/shared-role-preflight.sql) ·
[Installed administrator fixture](../../tests/direct_management/native_snapshot_selfservice.py)

## Evidence and remaining qualification

- Local PostgreSQL 18.6 Linux ARM64 development archives exercised provider
  installation and administrator-operated copy, CDC, stopped worker password
  rotation and cleanup. A later stock-package fixture also exercised a login
  with `CREATEDB` and `REPLICATION` in addition to `CREATEROLE`, modeling the
  Aiven administrator attributes. The records pin the archive and retain
  journaled-publication regression results.
  [Administrator evidence](../evidence/2026-12-31-m4-native-admin.json) ·
  [Aiven-style local fixture](../evidence/2026-12-31-m4-admission-and-wal.json)
- The stock control denied non-superuser extension creation. Earlier
  source password binding, rotation, logical dump exclusion and active
  revocation rehearsals used the role-scoped trusted control overlay.
  Repeat these cases with the frozen stock package installed by the provider.
  [Trusted rehearsal](../evidence/2026-12-31-m4-trusted-install.json) ·
  [Active revocation](../evidence/2026-12-31-m4-active-revocation.json) ·
  [Local source credentials](../evidence/2026-12-31-m4-local-source-and-upgrade.json)
- The 31 December 2026 review rendered the current package SQL and verified
  that both install guards run before control schema creation. The focused
  `shared_role_preflight`, `admin_capacity` and `stream_configuration`
  fixtures passed in a disposable PostgreSQL 18.6 container with networking
  disabled. The local image ID was
  `sha256:abc7eef7530112fb537c99e683a3e102e48c6ec4ac9f7dce49584c6e24f1549b`.
  [Focused fixture runner](../../tests/direct_management/fast_postgres.py)
- The [stock administrator lifecycle](../evidence/2026-12-31-managed-administration-and-recovery.json)
  passed on the original and rebuilt development archives. Run
  `make test-installed-managed-admin` to exercise the documented `lake_local`
  connection and default publication strategy. The provider owned the extension,
  control schema, credential table and launcher. The administrator rotated
  both credentials, recovered after revocation during copy and publication,
  and removed the subscription and its secrets. Its attempt to drop the
  provider's extension was denied, leaving the original owner and mirror intact.
  The fixture uses local SCRAM rules, simulated provider provisioning and
  disposable data. [Installed fixture](../../tests/direct_management/native_snapshot_selfservice.py)
- Hosted qualification requires confirmation of provider-controlled runtime
  identities and ownership, shared role grants, CREATEROLE or the worker's
  direct ADMIN OPTION, loopback SCRAM, launcher execution, storage access,
  and SQL logging and backup protections for recoverable credentials. Run
  `MANAGED_ADMIN_CHECK.sql` as `avnadmin` and exercise copy, CDC, credential
  rotation, revocation, restart and removal on disposable hosted data.
  [Packaged administration check](../../deploy/install/README.md#check-sql-managed-native-administration) ·
  [Security roadmap](../roadmap/security.md#trusted-extension-installation)

The ownership and grant model is accepted for the frozen provider-installed
scope. Hosted runtime and exact-candidate qualification remain open.
