# Mirror a separate PostgreSQL database into Iceberg

This walkthrough copies `application.public.orders` to
`analytics.replicated_data.orders`. The two databases can run on the same
server or different hosts. Install `lake_replication` on the destination.
The source needs PostgreSQL logical replication.

Choose journaled publication explicitly. The destination stores each
transaction in a PostgreSQL journal before acknowledging it to the source.
The publisher can apply the transaction to Iceberg later. For a mirror
in the application database, see [native direct](managed-direct.md) or
[local journaled replication](local-iceberg.md).

## 1. Prepare the source

Allow replication connections from the destination host. On the source,
enable logical decoding and size the slot and sender limits for all users
of the cluster. These example settings require a server restart.

```conf
wal_level = logical
max_replication_slots = 10
max_wal_senders = 10
```

In a disposable `application` database, run the following as the source
administrator. Set a password for `lake_source` with `\password lake_source`
in psql and configure server authentication.

```sql
CREATE TABLE public.orders (
    id bigint PRIMARY KEY,
    customer text NOT NULL,
    total numeric(12, 2) NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE ROLE lake_source LOGIN REPLICATION;
GRANT USAGE ON SCHEMA public TO lake_source;
GRANT SELECT ON public.orders TO lake_source;
CREATE PUBLICATION orders_pub FOR TABLE public.orders;
```

Updates and deletes require a usable replica identity, normally a primary key.
Use one publication per subscription.

## 2. Install the destination

Follow the [bundle installer](../../deploy/install/README.md) to provision
PostgreSQL 18, pg_lake, pgduck, object storage and the extension binaries.
Preserve existing entries in `shared_preload_libraries` when adding
`pg_extension_base`. Restart PostgreSQL after changing preloads.

In `analytics`, install the extensions as the installation administrator.

```sql
CREATE EXTENSION IF NOT EXISTS pg_lake CASCADE;
CREATE EXTENSION IF NOT EXISTS dblink;
CREATE EXTENSION lake_replication CASCADE;
```

Follow the [worker grant procedure](worker-runtime-grants.md) through the
`WORKER_GRANTS.sql` step to create the login `lake_worker`, grant the
required privileges and prepare the empty schema `replicated_data`. Use
the script from the same archive as the installed extension. Keep the
subscription administrator separate from the worker. An authorized
administrator can grant `lake_replication_admin` to the operator.

Create `/etc/lake_replication/lake_worker.env` on the destination as a
regular file owned by the PostgreSQL operating-system account with mode
`0600`. This example assumes a loopback destination connection. Replace
the password with the one set for the worker.

```text
LAKE_DESTINATION_USER=lake_worker
LAKE_DESTINATION_PASSWORD=replace-me
LAKE_DESTINATION_TLS_MODE=disable
```

The [destination login](worker-login-requirement.md) is required even
when local authentication allows a passwordless connection. In that case
omit the password line. A per-subscription file overrides the server's
`lake_replication.credential_file` setting.

By default, workers log to a private `lake_replication_logs` directory under
the PostgreSQL data directory. If you set `lake_replication.log_directory`,
use a directory owned by the PostgreSQL operating-system account with mode
`0700`. Existing log files must be regular files owned by that account with
mode `0600`.

## 3. Connect the subscription

Run the `CREATE SUBSCRIPTION orders_to_lake` example in the
[worker grant procedure](worker-runtime-grants.md) once in `analytics`.
Keep the worker file, destination schema, publication name and
`lake_publication_mode='journaled'` from that example. Replace its
`CONNECTION` value with the source connection for your deployment.
For a remote source using password authentication, the value has this form.

```text
host=source.example port=5432 dbname=application user=lake_source password=replace-me sslmode=verify-full sslrootcert=/etc/lake_replication/source-ca.crt
```

Use a trusted session. Inline credentials can appear in SQL history,
statement logs, stored connection details and backups. PostgreSQL does
not accept bind parameters in subscription DDL.

- Use one explicit TCP host. Remote connections default to `verify-full`
  and require an absolute CA path on the destination. Discovery, workers
  and slot cleanup use the same connection policy.
- For a disposable loopback lab, use `host=127.0.0.1` and
  `sslmode=disable`. The accepted modes are `verify-full` and `disable`.
- Connection URIs such as `postgresql://` are accepted. Percent-encode
  reserved characters in credentials. Service files, Unix sockets and
  multiple hosts are unsupported.

Registration returns before the supervisor finishes the copy. It normally
creates a persistent source slot named `orders_to_lake`. Allow one extra
slot for the temporary snapshot exporter. To reuse a slot, add
`create_slot=false, slot_name='my_slot'` to the subscription options.
The persistent `pgoutput` slot must be inactive, belong to the source
database and retain WAL from before the snapshot. Dropping the subscription
also drops the slot. Omit `enabled` and `copy_data`.

If the initial copy stops before cutover, the supervisor clears incomplete
staging and retries from a fresh snapshot. The persistent slot retains WAL
during the retry. The completed copy and its checkpoint commit together.

## 4. Verify a change

Check progress in `analytics` and wait for the initial copy to finish.

```sql
SELECT subscription_name, health_state, health_reason, service_state,
       source_lag_bytes, journal_lag_bytes, last_error
FROM lake_replication.subscription_status
WHERE subscription_name = 'orders_to_lake';
```

Insert an order in `application`.

```sql
INSERT INTO public.orders (id, customer, total) VALUES (1, 'Ada', 42.00);
```

Query the mirror in `analytics`. Once publication catches up, the query
should return Ada's order with a total of `42.00`.

```sql
SELECT id, customer, total FROM replicated_data.orders WHERE id = 1;
```

## 5. Operate the subscription

To rotate the source password, run `ALTER SUBSCRIPTION orders_to_lake DISABLE`
and wait for `service_state = 'stopped'`. Change the source password, then
run the following in a trusted destination session with the updated connection
string. Keep the same source cluster and database.

```sql
ALTER SUBSCRIPTION orders_to_lake
  CONNECTION 'host=source.example port=5432 dbname=application user=lake_source password=replace-me sslmode=verify-full sslrootcert=/etc/lake_replication/source-ca.crt';
ALTER SUBSCRIPTION orders_to_lake ENABLE;
```

To rotate destination credentials, replace the file atomically and set
its absolute path again. The supervisor restarts and reads the new values.

```sql
ALTER SUBSCRIPTION orders_to_lake
  SET (lake_credential_file = '/etc/lake_replication/lake_worker.env');
```

Monitor `lake_replication.subscription_status`, `lake_replication.metrics`
and the server and worker logs. Consult [operations](operations.md) and
[backup and recovery](upgrade-and-rollback.md) before removing a subscription
or changing the installed version.
