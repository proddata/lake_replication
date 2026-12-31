# lake_replication

[![CI](https://github.com/proddata/lake_replication/actions/workflows/ci.yml/badge.svg)](https://github.com/proddata/lake_replication/actions/workflows/ci.yml)
[![PostgreSQL License](https://img.shields.io/badge/license-PostgreSQL-blue.svg)](LICENSE)

**Mirror PostgreSQL tables into Apache Iceberg with logical replication.**

Keep your application writing to `public.orders` while analysts query
`orders_mirror.orders` through [pg_lake](https://github.com/Snowflake-Labs/pg_lake).
The extension copies existing rows, then applies committed inserts, updates
and deletes in the background. The mirror can lag behind the source.

Manage replication with PostgreSQL's `CREATE`, `ALTER` and `DROP SUBSCRIPTION`
commands. The extension starts and supervises the workers for you.

[Try the demo](#try-the-demo) · [Set up a mirror](#set-up-a-mirror) ·
[How it works](#how-it-works) · [Documentation](docs/README.md)

> [!IMPORTANT]
> **Beta in development.** The target is PostgreSQL 18 on Linux with a
> [pinned pg_lake runtime](deploy/install/COMPATIBILITY.md) and its local
> PostgreSQL catalog. Production qualification is [still open](docs/roadmap/release.md).

## Try the demo

Watch an order move from a PostgreSQL table to Iceberg. You'll need Git,
Make, Python 3 and Docker with Compose. The first build compiles pg_lake
and needs several gigabytes of disk space.

```sh
git clone https://github.com/proddata/lake_replication.git
cd lake_replication
git submodule update --init vendor/pg_lake
make poc-build
make poc-up
```

1. Open [localhost:8080](http://127.0.0.1:8080) and click **Connect replication**.
2. Wait for the three sample orders to appear on both sides.
3. Click **Insert order**, then **Update order**. Watch the same order ID
   change in the source table and then in the Iceberg query result.

The [demo](deploy/poc/README.md) uses two databases on one server and
exercises **journaled** replication. It uses local trust authentication
without TLS. Run `make poc-stop` to keep your data or `make poc-down` to
delete the demo containers and volumes.

## Set up a mirror

This example is independent of the demo. It uses **native direct**, the
default for a single database. Your application
tables and their Iceberg mirrors live in different schemas on the same
PostgreSQL primary. A subscription maps the tables in one publication to
the destination schema.

Start with a small `public.orders` table with a primary key. Follow the
[setup guide](docs/guides/managed-direct.md) to install the runtime, grant
the source and worker logins access, and prepare the worker credential file.

In a trusted `psql` session, set `source_conninfo` to the source login's
loopback connection string. Protect SQL history, logs and backups if it
contains a password. Run the following in the application database.

```sql
CREATE PUBLICATION orders_pub FOR TABLE public.orders;
CREATE SCHEMA orders_mirror;

CREATE SUBSCRIPTION orders_to_iceberg
  CONNECTION :'source_conninfo'
  PUBLICATION orders_pub
  WITH (
    lake_target = 'iceberg',
    lake_target_schema = 'orders_mirror',
    lake_native_worker = 'orders_worker',
    lake_credential_file = '/etc/lake_replication/orders.env'
  );
```

The initial copy begins after registration commits. Check the worker and
slot status before querying the mirror. At a quiet source, the confirmed
position should catch up to the published position.

```sql
SELECT service_state, slot_health, published_lsn, confirmed_flush_lsn, recovery_action
FROM lake_replication.native_subscription_status
WHERE subscription_name = 'orders_to_iceberg';
```

Once the copy finishes, compare the rows at a quiet moment. An empty
result means the two tables match at that point.

```sql
(TABLE public.orders EXCEPT ALL TABLE orders_mirror.orders)
UNION ALL
(TABLE orders_mirror.orders EXCEPT ALL TABLE public.orders);
```

Use `ALTER SUBSCRIPTION orders_to_iceberg DISABLE` to pause and
`ALTER SUBSCRIPTION orders_to_iceberg ENABLE` to resume. A paused
subscription can still retain WAL on the source.

## How it works

PostgreSQL's built-in logical replication apply worker cannot write to a
pg_lake Iceberg foreign table. The extension handles subscriptions marked
with `lake_target = 'iceberg'`. Ordinary PostgreSQL subscriptions keep
using the built-in worker.

```mermaid
flowchart LR
    A[Source tables] --> B[Logical slot]
    B -->|Native direct| C[Direct worker]
    B -->|Journaled| D[Receiver]
    D --> E[(Journal)]
    E --> F[Publisher]
    C --> G[pg_lake]
    F --> G
    G --> H[(Iceberg tables)]
```

1. **PostgreSQL** provides a consistent snapshot for the initial copy.
   A publication selects the source tables. A logical replication slot
   retains the write-ahead log (WAL) needed to follow changes.
2. **The extension and supervisor** start the copy and replication workers
   on the destination host, track progress and restart failed workers.
3. **The workers** apply inserts, updates and deletes in transaction order.
   They record durable progress so replication can resume after interruption.
4. **pg_lake and pgduck** write Iceberg data to S3-compatible storage.
   The Iceberg catalog lives in PostgreSQL, where readers query the mirrors.

### Choose a publication mode

Use the default for a same-database mirror. For a separate source, set
`lake_publication_mode = 'journaled'` in the subscription. The two modes
acknowledge changes at different points, which affects where a backlog
builds up during an outage.

| Decision | Native direct | Journaled |
| --- | --- | --- |
| Where it runs | One primary, one database | Same database, another database or a remote source |
| When the worker acknowledges WAL | After the mirror changes and their publication receipt commit together | After the source transaction commits to the destination journal |
| During a storage outage | Unpublished changes remain in source WAL | Capture can continue until the journal reaches its limits |
| Setup | [Same-database mirror](docs/guides/managed-direct.md) | [Local journal](docs/guides/local-iceberg.md) or [separate source](docs/guides/journaled-setup.md) |

With journaled replication, the source can receive acknowledgement before
readers see the change in Iceberg. Monitor publication progress separately
from capture progress. [Read the publication contracts](docs/design/direct-publication.md).

## Before deploying

- **Runtime.** Install the [extension and workers](deploy/install/README.md)
  on the destination. Provide pg_lake, pgduck, `pg_extension_base`, the
  [runtime patches](deploy/pg_lake/README.md) and object storage for the pilot.
  For [stock pg_lake 3.6 development](docs/guides/managed-direct.md#stock-pg_lake-development-option),
  use `./install.sh --verify-profile stock` and bounded, read-only
  `REPEATABLE READ` transactions. [Reader tests](docs/qualification/stock-reader.md)
  found mixed versions under `READ COMMITTED`. A separate
  source needs only PostgreSQL logical replication and the appropriate grants.
- **Tables.** Start with ordinary tables with primary keys and a stable
  schema. Native direct requires an explicit, unfiltered publication and an
  empty target schema. The initial copy has row and byte limits. Check [type and schema limits](docs/guides/support-boundaries.md)
  before registering tables. Development builds can [mirror nullable column additions](docs/guides/managed-direct.md#add-nullable-columns-in-development)
  on opt-in native subscriptions. REST catalogs are unsupported.
- **Operations.** Monitor [retained WAL and free space](docs/guides/native-pressure.md).
  For journaled subscriptions, check `lake_replication.subscription_status`
  for capture and publication lag. See [operations](docs/guides/operations.md)
  and [backup and recovery](docs/guides/upgrade-and-rollback.md).
- **Qualification.** The default runtime missed the one-hour drain deadline.
  The optional [ordered projection profile](docs/qualification/native-ordered-projection-36a4e99.md)
  passed on ARM64. Results apply to the tested configuration.

## Development

Initialize the [pg_lake submodule](docs/design/upstream-integration.md)
as shown in the demo. Development also requires Rust 1.85 and a C compiler.

```sh
make check                 # Rust, Python and configuration checks
make install-bundle        # Build the archive under dist/
make install-bundle-test   # Test the exported archive in the lab
```

[Documentation index](docs/README.md) · [Roadmap](docs/roadmap/README.md) ·
[PostgreSQL License](LICENSE)
