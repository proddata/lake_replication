# Security regressions

`cargo test --test worker_identity` exercises all four worker binaries with
private loopback protocol listeners. Missing/blank managed identities, a legacy
`LAKE_USER` alone, and a blank environment override of a valid file must fail
before connecting. Positive cases inspect the actual startup username from a
file and an explicit environment override, including Unicode and quotes.

Run the native packaged launcher regression with:

```sh
QUALIFICATION_ARCHIVE=/path/to/native-archive.tar.gz \
  python3 tests/security/worker_identity_probe.py
```

It checks missing/blank files, absence of the launcher's legacy user variable,
the configured destination-session login, copy, streaming, disable/enable and
source-slot cleanup. Its positive login is deliberately privileged; this tests
identity selection, not minimum grants or per-subscription isolation.

The separate minimum-grants lane uses the packaged `WORKER_GRANTS.sql` with a
fresh non-superuser login and a dedicated destination schema:

```sh
QUALIFICATION_ARCHIVE=/path/to/native-archive.tar.gz \
  python3 tests/security/worker_grants_probe.py
```

It removes PUBLIC database CONNECT/TEMPORARY privileges, checks that the recipe
rejects privileged logins/shared schemas, and exercises interrupted copy,
streaming mutations, nullable-column addition, worker/source/destination
restarts, password rotation, maintenance and operator cleanup. Negative tests
cover unrelated existing/future tables, raw secrets, server files, role changes,
launch settings and subscription management. This is a database-wide trusted
replication role with database-wide data-plane and storage capabilities.

## Journal and staging access

The packaged minimum-grants lane runs
[`journal_data_access.sql`](journal_data_access.sql). It seeds two journaled
subscriptions with distinguishable journal, streamed and initial-copy
payloads. It checks ordinary, credential-only, operator, runtime and
`pg_read_all_data` logins against the backing tables, the combined staging
view and selected helpers. The assigned worker can stage data across
subscriptions and can read source credentials only for its assigned
subscription. The fixture rolls back its changes.

Run the fixture on its own as the installer in a disposable database. Apply
the matching worker grant recipe first.

```sh
psql -X --dbname analytics -v worker_login=lake_worker \
  --file tests/security/journal_data_access.sql
```

## Journal retention report

Run this fixture as the installer in a fresh disposable PostgreSQL 18 database
with `lake_replication` installed. It seeds journal and staging data, uses a heap
stand-in to exercise the SQL initial-copy cutover, and checks aggregate counts
and ages, DBA access, checkpoint-aware maintenance, failed-copy reset, and
stream abort. The fixture writes data to the database.

```sh
python3 tests/security/journal_retention.py 'dbname=analytics'
```

To test the copy from an extracted bundle, pass
`--script /path/to/JOURNAL_RETENTION.sql`.

## Other regressions

`make check` runs `test_secure_log.py`, compiling and exercising the launcher's
actual POSIX log opener. It checks private creation and append, unsafe file and
directory permissions, symlinks, hardlinks, FIFOs, and nonregular files. Foreign
ownership checks require root and also run in the Linux build container.

Run the SQL regression against an existing locally cached PostgreSQL 18 image:

```sh
python3 tests/security/probe_sql.py --image YOUR_CACHED_PG18_IMAGE
```

The probe creates a disposable cluster, bypassing image initialization scripts,
with `standard_conforming_strings=off` and `client_encoding=LATIN1`. It publishes
a random port on loopback and removes the container afterward. The image must
provide `bash`, PostgreSQL tools on PATH, and a `postgres` OS user.

The worker test verifies UTF-8 and standard-string startup settings, exact
round-trips of quotes, backslashes, Unicode, JSON, and an injection payload under
both string modes, and replication-protocol startup. A positive control executes
the old escaping against a temporary table to prove the regression is detectable.
The fix uses explicit escape literals shared by all four workers; this is not a
conversion of the simple-query client to the extended parameterized protocol.

Launcher log configuration and upgrade permissions are documented in
[the operations guide](../../docs/guides/operations.md#structured-worker-logs).

Run the native TLS regression using a cached PostgreSQL 18/pg_lake destination
image with its compiler, OpenSSL, and `gosu` installed:

```sh
python3 tests/security/probe_tls.py --image YOUR_CACHED_DESTINATION_IMAGE
```

It builds and installs the current extension inside a disposable container,
creates a short-lived test CA and TLS/plaintext servers, and checks discovery,
managed worker policy, access restrictions, URI input, and source slot cleanup.
Bad CAs, wrong hostnames, and plaintext servers must be refused. The worker
integration check also verifies that an environment override cannot disable the
stored policy. Two authenticated destination logins exercise credential and TLS
access to assigned subscriptions, cross-subscription denial, `SET ROLE`,
reassignment, and revocation. No object storage or Iceberg publication is needed
for this probe.

For the same-version beta.5 upgrade, build the new release archive and set
`QUALIFICATION_ARCHIVE` to it, then run:

```sh
python3 tests/security/archive_tls_upgrade.py --old-archive /path/to/pre-policy-beta5.tar.gz
```

This uses the actual old and new archives with private PostgreSQL and object
storage volumes. It drains the old subscription, replaces the installed image
with the server stopped, and applies only the refresh script extracted from
the new archive. Checks cover refusal while enabled, transactional rollback,
helper privileges and extension membership, preserved checkpoints and initial
copy, replay and streaming after handoff/restart, source-slot cleanup, and
removal of the refreshed helper with the extension.
