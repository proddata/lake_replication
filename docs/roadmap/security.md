# Security roadmap

This checklist tracks implementation and qualification of worker privileges and
data-protection boundaries after the SQL literal, log-file, and source TLS
hardening work.

- [x] **Require an explicit destination worker login.** Launcher-managed
  workers require a non-empty `LAKE_DESTINATION_USER`; the launcher no longer
  supplies `LAKE_USER=postgres`. Missing/blank identities fail before destination
  connection or child startup. Standalone CLI fallback is unchanged. The
  [implementation and local evidence](../guides/worker-login-requirement.md) include
  operator migration instructions. This does not establish minimum grants or
  per-subscription isolation, and final-commit native qualification is pending.

The [delegated native lifecycle test](../qualification/m4-development.md#delegated-native-creation-and-recovery)
also exercised a dedicated operator without database-wide administrator
or credential-table privileges. This local test used a provider binding
and separate SCRAM source. Review provider logging of failed connection
statements before running this profile with hosted credentials.

The [SQL-managed administrator test](../qualification/m4-development.md#sql-managed-native-administration)
exercised worker credential registration, rotation and removal. Native worker
passwords travel through private pipes at launch. The database stores
recoverable credentials. Review SQL and bind parameter logging, physical
backup protection, privileged access and restore procedures before hosted use.

- [x] **Keep local native passwords out of subscription DDL and extension data dumps.**
  The [local source rehearsal](../qualification/m4-development.md#local-source-credentials-and-journal-recovery)
  bound the source password as a protocol parameter, checked the extension dump
  and rotated both logins while stopped. This applies to SQL-managed
  `lake_local` connections only. Hosted logging and backup controls remain open.

- [x] **Define and locally qualify non-superuser runtime grants.** The packaged
  `WORKER_GRANTS.sql` names control, journal, sequence and admission privileges
  and scopes destination CREATE to a dedicated schema. Its 61-check native
  ARM64 regression covers copy, publication, recovery, nullable-column changes,
  credential rotation, maintenance and cleanup without superuser/admin role
  membership, plus explicit unrelated-table and administrative denials. See the
  [profile and limits](../guides/worker-runtime-grants.md). Final-commit native AMD64/ARM64
  qualification remains pending; these trusted data-plane grants do not
  establish per-subscription or object-store isolation.

- [ ] **Qualify credential access scoped to assigned subscriptions.** Journaled
  `source_credentials(bigint)` and `source_tls_settings(bigint)` use the
  authenticated login and the subscription's `lake_journal_worker` assignment.
  The [operator procedure](../guides/worker-runtime-grants.md#reassign-or-revoke-a-journaled-worker)
  covers reassignment and revocation. The [focused PostgreSQL 18 regression](../../tests/security/README.md)
  passed cross-subscription denial, session identity, reassignment, revocation,
  and the native generation-gated credential path. Final-commit packaged
  qualification is pending.

- [x] **Verify journal and staging access within one trusted domain.** In the
  [focused PostgreSQL 18 fixture](../../tests/security/README.md#journal-and-staging-access),
  ordinary logins, credential-role members and replication administrators
  cannot read replicated rows in the journal, streamed storage or initial-copy
  stores. The packaged worker can stage and read replicated data across
  subscriptions. PostgreSQL's `pg_read_all_data` role can read staged payloads
  across subscriptions, including from both backing stores and the combined
  row view. See the [operator access matrix](../guides/worker-runtime-grants.md#access-to-journal-and-staged-rows).
  The packaged worker-grants lane includes this fixture. Final-commit packaged
  qualification remains pending.

- [ ] **Document and qualify retention across all data copies.** The
  [retention report](../guides/operations.md#journal-and-staging-retention)
  and [installed checks](../qualification/m4-development.md) cover bounded
  published cleanup, incomplete copies and stream abort. Managed drop, restore,
  backups and external log retention still require separate evidence. Published
  journal transactions already have checkpoint-aware maintenance and a default
  one-day retention policy. Document what remains in unpublished or incomplete
  transactions, interrupted initial copies, PostgreSQL WAL, logical/physical
  backups, and worker error logs. Verify cleanup after successful publication,
  failed copies, subscription removal, and restore, without deleting data needed
  for replay. Explain that deleting live rows does not remove copies retained in
  backups or WAL, and define the operator's backup and log retention obligations.

- [ ] **Qualify resource limits beyond committed journal payload.** Current
  managed journal admission defaults to eight committed unpublished transactions
  and 64 MiB of normalized payload per subscription. The
  [operations guide](../guides/operations.md#staging-and-journal-admission-beta4) explicitly
  excludes decode buffers, incomplete streamed transactions, and physical
  storage overhead from that budget. The [local pressure tests](../qualification/m4-development.md#managed-administrators-and-shared-pressure)
  cover a database limit on encoded resumable snapshot data, running native
  subscriptions, configured CDC buffers and overlapping slot WAL ranges.
  The [installed alert check](../qualification/m4-development.md#administrator-admission-and-wal-alerts)
  verified a critical native WAL threshold during shared spill pressure.
  The [hosted retention check](release.md#hosted-slot-retention-qualification)
  covers provider policy, disk capacity and response time.
  Measure physical disk and memory separately. Exercise large/open source
  transactions, interrupted copies, publication outages, and multiple
  subscriptions; measure process memory, total staging/journal storage, and
  retained source WAL. Define aggregate limits or deployment controls, alerts,
  and a recovery procedure that preserves acknowledged data. Keep source WAL
  exhaustion and any retention-limit-induced slot invalidation in that procedure.

Review the resulting threat model and release implications before closing these
items; existing dependency scans and replication qualification do not establish
that these privilege, retention, and resource boundaries are enforced.

## Trusted extension installation

The shipped control file retains PostgreSQL’s defaults (`superuser = true`,
`trusted = false`). Provider installation remains required. The
[ownership review](../qualification/managed-ownership.md) records the selected
model for the [first release](replication.md#first-release-implementation-scope). In PostgreSQL’s
trusted model the installer owns the extension and the bootstrap superuser
normally owns its objects. The [installed development rehearsal](../qualification/m4-development.md#trusted-installation-rehearsal)
tested that split with a role-specific control file and unchanged package SQL.
[Extension control file](../../extensions/lake_replication/lake_replication.control) · [PostgreSQL 18 extension installation](https://www.postgresql.org/docs/18/sql-createextension.html) · [Managed administration](../guides/managed-direct.md#delegated-administration-on-managed-postgresql)

- [x] **Exercise a restricted trusted install locally.** The packaged script
  fixes its search path and checks the recorded installer before migrations.
  A non-superuser needs database CREATE and provider-granted administrator
  privileges. A separate login with CREATE alone was denied. Reused shared
  roles must be unprivileged group roles without parents. The installer rejects
  non-superuser grantors and non-superuser members with ADMIN OPTION.
  Preflight also checks prerequisite ownership, the launcher registration
  function signature and schema, default grants, nested memberships and isolation level.
  Local tests cover revoked and non-inherited administrator grants and
  pin installation to heap storage in the database default tablespace.
  [Installer checks](../../extensions/lake_replication/package-install-preflight.sql) · [Shared roles](../../extensions/lake_replication/shared-role-preflight.sql)

- [x] **Guard extension removal in a loaded development installation.**
  The [integrated removal checks](../qualification/m4-development.md#extension-removal-and-upgrade-rehearsal)
  exercised running and stopped subscriptions, source and spill cleanup,
  `CASCADE`, `DROP OWNED`, clean removal and retained mirrors. Configured
  spill cleanup also ran with separate customer and provider owners.
  [Removal procedure](../guides/upgrade-and-rollback.md#remove-the-extension-safely)

- [x] **Exercise committed provider revocation locally.** The
  [administrator and cross-database tests](../qualification/m4-development.md#fresh-rebuild-and-administrator-revocation)
  checked inherited access in two databases, the existing extension owner
  after revocation and successful operation after re-grant. The
  [installation race](../qualification/m4-development.md#administrator-admission-and-wal-alerts)
  also verifies rollback when a provider revoke commits before the
  trusted script checks administrator membership.

- [x] **Stop active SQL-managed native publication after observed revocation.**
  The [installed rehearsal](../qualification/m4-development.md#active-revocation-and-reader-routing)
  revoked the original administrator between transactions. It verified
  supervisor exit, retained slot position and explicit restart after
  re-grant. The [initial copy test](../qualification/m4-development.md#managed-administrators-and-shared-pressure)
  also verifies that revocation between pages leaves the mirror unpublished.
  The [in-flight CDC test](../qualification/m4-development.md#administrator-admission-and-wal-alerts)
  verified that an admitted transaction can finish and the next waits for
  explicit restart. Revocation after installation authorization and during
  package migrations remains outside this coverage.

- [ ] **Qualify the hosted runtime.** Assume the provider supplies pg_lake,
  matching extension binaries, SQL and control files. Verify the
  `pg_extension_base` preload, administrator grant, source authentication,
  worker capacity, object storage and protected credential files where required. The [packaged read-only check](../../deploy/install/README.md#check-sql-managed-native-administration)
  inspects SQL prerequisites under the intended administrator identity and
  optionally checks free slots and WAL senders across the cluster.
  The install SQL creates C functions and event triggers
  and registers the launcher. Its background workers start the supervisor under
  the PostgreSQL OS account. Verify the exact provider PostgreSQL and pg_lake
  builds, trusted binary and file ownership, and worker startup and shutdown
  on that service. [Bundle installer](../../deploy/install/README.md) · [Launcher registration](../../migrations/0023_base_worker_lifecycle.sql) · [Launcher implementation](../../extensions/lake_replication/lake_replication.c)

- [ ] **Future customer installation only. Review ownership and grants before enabling trusted installation.**
  The spill launcher checks extension membership and privileged owners for
  its helpers. Streaming and keeper selection check provider object ownership.
  Installed checks require a fixed search path with `pg_temp` last and no
  PUBLIC execution on control-schema `SECURITY DEFINER` functions. Registration
  grants worker preparation explicitly. Review C entry points, event triggers,
  dependency schemas, temporary objects and dynamic functions across supported scripts.
  Verify shared-role provisioning, concurrent role changes and membership
  revocation across databases with the provider. Confirm that
  extension ownership confers only the intended privileges. [Spill cleanup](../../extensions/lake_replication/lake_replication.c) · [Native status](../../extensions/lake_replication/native-status.sql) · [Worker grants](../../deploy/install/worker-grants.sql) · [PostgreSQL 18 extension guidance](https://www.postgresql.org/docs/18/extend-extensions.html)

- [x] **Exercise a packaged provider-only update on disposable data.**
  The [development archive rehearsal](../qualification/m4-development.md#packaged-development-update-and-read-only-iceberg-restore)
  verified restored reader access, extension membership, dump registrations,
  journal replay and a fenced read-only Iceberg clone. The update requires
  explicit build and installation flags and refuses customer-writable schemas.

- [ ] **Qualify fresh installation, recovery and removal with the chosen owner.**
  Verify candidate backup and recovery, reader rollback, shared roles across
  databases and interrupted removal on the hosted service. The
  [first-release scope](release.md) permits rebuilding prerelease databases
  from scratch. Historical binary upgrades are optional development coverage.
  [Recovery guide](../guides/upgrade-and-rollback.md) · [Uninstaller](../../deploy/install/uninstall.sh)
