# Explicit launcher-managed worker login

Launcher-managed workers require an explicit destination login. A fresh
development installation can obtain the native worker login and password from
SQL-managed credentials when a trusted database administrator registers a local
native subscription without `lake_credential_file`. That workflow uses
`lake_native_worker` and `lake_replication.set_native_worker_credentials`, and
the launcher delivers the login over a private pipe. See the
[database administrator workflow](managed-direct.md#database-administrator-workflow).

## File-based configuration

Journaled subscriptions, file-based native subscriptions and the restricted
native operator workflow require a non-empty `LAKE_DESTINATION_USER` in their
credential configuration. The receiver, publisher, initial-sync worker and
supervisor share the managed identity check. Missing, empty or whitespace-only
identities fail before a destination connection or child-worker startup. An
explicit blank environment value also fails. The standalone CLI retains its
legacy username fallback.

Configure a private regular file owned by the PostgreSQL operating-system user
with mode `0600`, for example:

```text
LAKE_DESTINATION_USER=your_existing_worker_login
LAKE_DESTINATION_PASSWORD=replace-if-needed
LAKE_DESTINATION_TLS_MODE=disable
```

`disable` is for a trusted local/plaintext destination; use the documented
verified TLS settings for remote destinations. Passwordless authentication still
requires the username: omit the password entry when it is not needed. Select
the file globally with `lake_replication.credential_file` or per subscription
with `lake_credential_file`. A restricted native operator's resolved file path
must match its provider binding. [Restricted operator workflow](managed-direct.md#restricted-operator-workflow)

After correcting an invalid file, disable and enable the subscription to reload
it. An installation administrator can also reapply the subscription's
credential-file setting. Before replacing worker binaries, follow the
coordinated backup and stopped-server [upgrade procedure](upgrade-and-rollback.md).

Use the [runtime grant recipe](worker-runtime-grants.md) to provision a fresh
non-superuser login and dedicated schema. For journaled subscriptions, set
`lake_journal_worker` to the configured login so it can use the credential
getters. Staging and journal access, retention, and aggregate resource controls
remain in the [security follow-up](../roadmap/security.md).

## File-based validation

[Structured evidence](../evidence/2026-11-13-worker-login-requirement.json) records
the exact locally built ARM64 archive, runtime source hashes, raw result paths,
control archive and excluded harness attempts. Concurrent demo edits are excluded.

- Two host-native Rust integration tests exercise 32 cases through the four
  real executable entry points. Negative cases cover no username/file, legacy
  user alone, missing file entry, blank/whitespace values and a blank environment
  override. Positive cases inspect the PostgreSQL startup username, including
  Unicode and quotes, from the file and from an explicit environment override.
  Private loopback listeners prove the negative cases never connect.
- Nineteen native archive checks cover actual launcher failures, no initial
  copy or source slot for missing/blank identities, no password in those error
  logs, configured destination-session identity, no injected legacy user,
  copy, streaming, disable/enable, source-slot cleanup and postmaster stability.
- The standard native packaged integration suite passes 57 checks, including
  source outage, restart, interrupted initial copy, upgrade contracts and uninstall.
- The preserved pre-change archive fails the new requirement check and starts
  source replication for the missing-identity subscription, confirming the
  regression distinguishes the previous fallback behavior.
- Repository `make check` passes. Private fixtures are removed.

The positive native login is deliberately privileged to isolate identity
selection. These tests do not establish minimum grants or subscription isolation.
The earlier [790-check native result](../qualification/beta5-d5e05d2-native-qualification.md) belongs
to committed `d5e05d2`; it does not qualify this subsequent login change.
Final-commit native AMD64/ARM64 qualification and the deferred 24-hour soak
remain outstanding. No release is published by this work.
