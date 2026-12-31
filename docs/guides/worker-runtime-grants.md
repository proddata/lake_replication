# Non-superuser destination worker grants

Use the bundle's `WORKER_GRANTS.sql` to provision a fresh destination runtime
login for PostgreSQL 18 and the qualified pg_lake runtime. The recipe grants
specific existing objects and capabilities; it does not grant superuser,
replication-administrator membership, database/schema ownership, role creation,
server-file access, or blanket/default privileges on application tables.

Run setup as the extension installer in the destination database:

```sql
CREATE ROLE lake_worker LOGIN INHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE
    NOREPLICATION NOBYPASSRLS;
CREATE SCHEMA replicated_data;
```

Set a password using `psql`'s `\password lake_worker` when the destination
requires password authentication. Keep credentials in the private worker file,
then apply the script from the unpacked matching archive:

```sh
psql -X -v ON_ERROR_STOP=1 --dbname analytics \
  -v worker_login=lake_worker -v destination_schema=replicated_data \
  --file WORKER_GRANTS.sql
```

The login and dedicated schema must already exist. The script rejects privileged
role attributes, administrator/elevated role membership, `NOINHERIT` logins and
shared/reserved destination schemas. Validation and grants are transactional;
applying the script twice is supported. Use a fresh login: this additive recipe
does not remove pre-existing privileges or audit every inherited application ACL.
Reapply and requalify after extension or pg_lake upgrades that change the runtime
objects or permissions.

Select the same schema and an explicit login file in the subscription, using
the administrator's destination connection:

```sql
CREATE SUBSCRIPTION orders_to_lake
  CONNECTION 'host=source.example dbname=application user=lake_source sslmode=verify-full sslrootcert=/etc/lake_replication/source-ca.crt'
  PUBLICATION orders_pub
  WITH (lake_target='iceberg', lake_publication_mode='journaled', lake_target_schema='replicated_data',
        lake_journal_worker='lake_worker',
        lake_credential_file='/etc/lake_replication/lake_worker.env');
```

The source needs its separately configured authentication and replication
permissions. The destination file contains a non-empty
`LAKE_DESTINATION_USER=lake_worker`, the destination password if needed and the
appropriate destination TLS settings. See the [login requirement](https://github.com/proddata/lake_replication/blob/main/docs/guides/worker-login-requirement.md).
No source or destination passwords are stored by this grant script.

## Reassign or revoke a journaled worker

The credential getters check the authenticated PostgreSQL login against the
subscription assignment and its `lake_replication_worker` privileges on each
call. A login may be assigned to several subscriptions. An existing journaled
subscription with no assignment denies non-superuser credential reads until an
administrator assigns its login. A PostgreSQL superuser can read the protected
source catalog directly and can use the journaled getters on an unassigned
subscription.

Provision the replacement login and its credential file first. Ensure it has
the grants and mirror ownership required to resume the existing subscription.
Disable the subscription and wait for its worker processes to exit before
changing the assignment and restarting it:

```sql
ALTER SUBSCRIPTION orders_to_lake DISABLE;
```

```sql
ALTER SUBSCRIPTION orders_to_lake SET (
    lake_journal_worker='replacement_worker',
    lake_credential_file='/etc/lake_replication/replacement_worker.env'
);
ALTER SUBSCRIPTION orders_to_lake ENABLE;
```

Journaled subscription changes that update or remove launch configuration can
return SQLSTATE `55P03` if a credential getter ran in a transaction that is
still open. Commit or roll back that transaction and retry the command. Use
short transactions for calls to the credential getters.

To leave a stopped subscription unassigned, set `lake_journal_worker=''`.
Revoking the runtime role or removing the login also denies subsequent reads.
A new role created under the old name requires a fresh assignment because the
assignment uses the PostgreSQL role OID. After a logical rebuild, verify and
reapply the assignment for the destination catalog before enabling. Rotate the
source password if the previous worker must lose access to credentials it
already retrieved.

## Permission boundaries

| Capability | Why it is required |
|---|---|
| CONNECT and TEMPORARY on the destination database | Worker connections and Iceberg UPDATE tracking |
| `lake_replication_worker` membership and subscription assignment | Protected source credential/TLS getters for assigned journaled subscriptions |
| `lake_read_write` membership | pg_lake read/write and Iceberg creation capabilities |
| USAGE and CREATE on the dedicated destination schema | Workers create and own destination tables, including nullable-column schema evolution |
| Named control-table/view and column grants | Initial copy, journal/checkpoints, publication, continuity and service/maintenance status |
| USAGE on two named journal/batch sequences | Allocating transaction and publication identifiers |
| EXECUTE on named restricted admission functions | Runtime fences, copy leases, streaming admission and staging |

The script deliberately leaves launch configuration read-only, raw source
credentials and cleanup metadata unreadable, and source identity/policy fields
outside the granted update columns. It adds no `ALTER DEFAULT PRIVILEGES` or
`GRANT ALL ON ALL TABLES` rules. Existing destination tables need reviewed
ownership/permissions: the worker must own tables it will alter. The tested
path lets it create those tables in its dedicated schema.

### Access to journal and staged rows

Use the journaled runtime recipe within one trusted replication domain per
database. The recipe gives a worker read and write access across journaled
subscriptions. The `lake_journal_worker` assignment limits the protected
credential getters. Review or revoke the separate runtime grants when
decommissioning a login. Membership in `lake_read_write` also conveys pg_lake
engine and storage capabilities. Use separate deployments for mutually
untrusted tenants.

| Destination role | Access under the extension defaults and packaged recipe |
|---|---|
| Ordinary login or membership in `lake_replication_worker` alone | No access to replicated rows in the journal or initial-copy stores |
| Journaled worker provisioned by `WORKER_GRANTS.sql` | Read and write access to journal and streamed data across subscriptions. Read and write access to copy chunks and the `initial_copy_rows` view, which includes legacy rows. The legacy backing table has no direct runtime grant. |
| `lake_replication_admin` alone | Access to journal admission counts and limits. No access to replicated rows through journal tables, staging tables, the combined row view or the checked helpers. |
| `pg_read_all_data` | Read access to journal rows, streamed changes, both initial-copy stores and the combined row view. PostgreSQL gives this role database-wide SELECT and schema USAGE. The separate source-credential table uses RLS. |
| PostgreSQL superuser | Full access to journal and staging data |

Review inherited roles, explicit grants on views and staging objects, and
default privileges in the destination database when assessing access to
replicated row data. Review object-store permissions separately.

## Qualification

The packaged regression is `tests/security/worker_grants_probe.py`. It starts
from a fresh login without superuser, CREATEDB, CREATEROLE, REPLICATION,
BYPASSRLS or administrator membership, removes PUBLIC CONNECT/TEMPORARY on the
private destination database, and applies the exact script extracted from the
archive. It covers copy interruption, streaming mutations and schema evolution,
worker/source/destination restart, credential rotation, maintenance, cleanup
and explicit access denials. The expanded local ARM64 regression passes all 61 checks. Repository `make check` also
passes. The earlier failure without TEMPORARY is retained as evidence that
Iceberg UPDATE tracking needs that capability. See the
[structured results](https://github.com/proddata/lake_replication/blob/main/docs/evidence/2026-11-13-worker-runtime-grants.json)
for exact archives, inputs, denied operations and excluded exploratory attempts.

These are historical local results for the tested PostgreSQL 18/pg_lake
runtime and worker login code. The [scoped getter regression](https://github.com/proddata/lake_replication/blob/main/tests/security/README.md)
covers the credential assignment separately. Final-commit native AMD64/ARM64
qualification remains required. The
[journal data ACL fixture](https://github.com/proddata/lake_replication/blob/main/tests/security/README.md#journal-and-staging-access)
passed on a disposable PostgreSQL 18.6 installation with a stub for the
pg_lake role and no Iceberg workload.
