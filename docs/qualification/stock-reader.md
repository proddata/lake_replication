# Cross-table readers on stock pg_lake

A limited reader login observed mixed epochs in 3 of 600 `READ COMMITTED`
statements when full-query pushdown was disabled on stock pg_lake `8180647d4535`.
`REPEATABLE READ READ ONLY` saw zero mixed epochs in the same workload and
kept both mirrors at the transaction's heap snapshot. This is evidence for
short, explicit read-only transactions on the local PostgreSQL catalog. The
existing [statement snapshot prerequisite](../guides/managed-direct.md#configure-readers)
covers the separate `READ COMMITTED` profile.

## Concurrent comparison

The [fixture](../../tests/local_iceberg/stock_reader.py) provisions fresh
PostgreSQL, pgduck and MinIO volumes with no subscriptions or slots. A writer
updates two application heaps and two Iceberg mirrors to the same epoch in
one PostgreSQL transaction. A separate login has SELECT grants for the test
tables. It rotates a join on a stable payload and a pair of scalar subqueries,
using each query as both a plain statement and a prepared statement. Each
reader transaction runs one mirror statement and its heap control.

| Reader full-query pushdown | Isolation | Mixed mirror epochs / reads | Concurrent writer commits |
| --- | --- | ---: | ---: |
| On, default | `READ COMMITTED` | 0 / 200 | 8 |
| On, default | `REPEATABLE READ` | 0 / 200 | 12 |
| Off | `READ COMMITTED` | 3 / 600 | 33 |
| Off | `REPEATABLE READ` | 0 / 600 | 32 |

With default pushdown every mirror plan used one `Query Pushdown` node. With
full-query pushdown disabled the scalar subquery plans used two separate
`Foreign Scan` nodes, and the join plans used a foreign join scan. The first
mixed prepared join returned `4|5` while its heap control returned `5|5`.
Two prepared scalar-subquery reads mixed epochs, the first returning
`19|20` while its heap control returned `20|20`. The comparisons sample real
writer commits and the number of mixed reads can vary. The default-path
result covers the four observed plans and the short run.

Each run also establishes a reader snapshot with a heap query, commits a new
epoch on the writer, then opens both mirrors for the first time in that reader
transaction. `READ COMMITTED` sees the newer epoch on the subsequent statements.
`REPEATABLE READ` retains the old heap and mirror epoch across the commit.
In both modes fresh transactions and reused prepared statements see the final
epoch and both mirror tables match their heaps exactly. All 49 fixture checks
pass in each run. The `READ COMMITTED` split is a recorded diagnostic outcome.

## Upstream source comparison

On December 31, 2026, the public default branch `main` resolved to
`479ebe1f51fdb7b809eeb95473fa54a970bd1da9` (December 22, 2026). Both this
revision and the pinned revision call `GetTransactionSnapshot()` in
`CreatePgLakeScanSnapshot`, once per invocation. The default branch's local
Iceberg path passes that snapshot into `GetTableDataFilesForScan` when it
loads files. The pinned code instead passes it into
`GetTableDataFilesFromCatalog`. [Default-branch snapshot selection](https://github.com/Snowflake-Labs/pg_lake/blob/479ebe1f51fdb7b809eeb95473fa54a970bd1da9/pg_lake_table/src/fdw/snapshot.c#L102-L115) · [Default-branch catalog lookup](https://github.com/Snowflake-Labs/pg_lake/blob/479ebe1f51fdb7b809eeb95473fa54a970bd1da9/pg_lake_table/src/fdw/snapshot.c#L226-L246) · [Pinned snapshot selection](https://github.com/Snowflake-Labs/pg_lake/blob/8180647d4535fdb1ed223f92f301ba6094a8ec3e/pg_lake_table/src/fdw/snapshot.c#L81-L93) · [Pinned catalog lookup](https://github.com/Snowflake-Labs/pg_lake/blob/8180647d4535fdb1ed223f92f301ba6094a8ec3e/pg_lake_table/src/fdw/snapshot.c#L194-L212)

Separate foreign scan nodes can invoke the snapshot builder independently.
At `READ COMMITTED`, those calls can see different commits within one SQL
statement. `REPEATABLE READ` returns a single PostgreSQL transaction snapshot
across those calls. The repository prerequisite uses the executor's active
snapshot for its guarded reader path. This source review establishes that the
upstream default branch still selects snapshots at scan scope. The measured
outcomes apply to the pinned runtime. [Default-branch foreign scan](https://github.com/Snowflake-Labs/pg_lake/blob/479ebe1f51fdb7b809eeb95473fa54a970bd1da9/pg_lake_table/src/fdw/pg_lake_table.c#L1738-L1748) · [Default-branch full query pushdown](https://github.com/Snowflake-Labs/pg_lake/blob/479ebe1f51fdb7b809eeb95473fa54a970bd1da9/pg_lake_table/src/planner/query_pushdown.c#L2077-L2089) · [Local catalog prerequisite patch](../../deploy/pg_lake/patches/local-catalog-runtime.patch)

## Reproduce

Use the local Docker context and the cached [demo image](../../deploy/poc/README.md)
with stock pg_lake. The fixture refuses repository patch markers, checks the
reader plan and isolation, and removes its own containers and volumes. It
writes image IDs, input hashes, plans, first mixed reads and exact-row checks
to `.qualification/<project>/results.json`.

```sh
export PUSH_PG_LAKE_IMAGE=lake-replication-poc:8180647-pg18
export PUSH_STORAGE_IMAGE=quay.io/minio/minio@sha256:a1ea29fa28355559ef137d71fc570e508a214ec84ff8083e39bc5428980b015e
export PUSH_STORAGE_INIT_IMAGE=quay.io/minio/mc@sha256:aead63c77f9db9107f1696fb08ecb0faeda23729cde94b0f663edf4fe09728e3
python3 tests/local_iceberg/stock_reader.py --iterations 200
python3 tests/local_iceberg/stock_reader.py --iterations 600 --disable-full-pushdown
```

Both runs used Linux ARM64, PostgreSQL `18.7` (`18.7-1.pgdg12+5`), pg_lake `3.6`
at `8180647d4535fdb1ed223f92f301ba6094a8ec3e`, and local image ID
`sha256:d5f67045b1fa693a6e9d72f0d2218b3922390a5888cc7adc2d5021bed29929d1`.
The `pg_lake_table.so` SHA-256 was
`14cfaa2f983e7870250c32b5b5c119d695b4094c6a8fc3bc7efb87a3a47521f9`.
The harness ran from working-tree inputs on
`d8c1bfd4a9bd7d03ceb0924c4f360661f6350b9d` with fixture SHA-256
`a7280312245de1f34616160336a2e39b5639e5fe00e4a0c63b8ba219afb884be`.

| Local project | Results SHA-256 |
| --- | --- |
| `lake-push-probe-20261231-145146-c2be84b8` | `69bb3f21382b5c70c03ae6d41c4b1038ef6bf6c757eecae8a0d84fa456f313f6` |
| `lake-push-probe-20261231-145144-1a84c526` | `2fb17bd0dc49a2eefc075739cac188ef3123bf0e03b50bdb60f13c2cc6a15b98` |

The fixture exercises direct SQL writes, two one-row tables and short-lived
reader transactions. Installed publisher behavior, connection pools, long
snapshot retention with maintenance, external catalogs and the default-branch
binary remain outside this comparison.

## Installed native direct reader test

The [installed fixture](../../tests/local_iceberg/managed_stock_reader.py)
uses the same stock runtime and fresh-install procedure as the
[publication lifecycle test](stock-pg-lake.md). It bootstraps two one-row
heaps into Iceberg through one default native direct subscription. Each source
transaction changes both heaps. The worker publishes the change, and a fresh
observer verifies that both mirrors show the new epoch and the native receipt
has advanced.

Two persistent connections use a restricted reader login and explicit
`REPEATABLE READ READ ONLY`. One keeps full-query pushdown enabled. The
other disables it, and the scalar-subquery plans use two foreign scans.
Both pin their snapshot with a heap query before each source transaction.
They alternate between first opening the mirrors after publication and
reading the mirrors both before and after publication. Each connection
reuses plain and prepared joins and scalar subqueries, then reruns all four
query forms in a fresh transaction on the same backend.

All 41 assertions passed. In each pushdown setting, all 48 mirror reads
after publication kept the pinned epoch, including 24 reads in transactions
that first opened the mirrors after publication. The 24 before-publication
checks in each setting also matched the heap epoch. After all 12 publications,
every query form saw epoch 12 on both mirrors in a fresh transaction. Both
mirrors matched their heaps exactly, and the published LSN, replay floor and
slot confirmed flush all reached `0/257A030`.

The test ran on Linux ARM64 with PostgreSQL `18.7-1.pgdg12+5` and stock
pg_lake `3.6` at `8180647d4535fdb1ed223f92f301ba6094a8ec3e` in image
`sha256:d5f67045b1fa693a6e9d72f0d2218b3922390a5888cc7adc2d5021bed29929d1`.
The installed `pg_lake_table.so` SHA-256 was
`14cfaa2f983e7870250c32b5b5c119d695b4094c6a8fc3bc7efb87a3a47521f9`.
The `lake_replication-0.1.0-beta.5.tar.gz` development archive reported
`d8c1bfd4a9bd7d03ceb0924c4f360661f6350b9d-dirty` and had SHA-256
`bc81c7e84d4a6fd3ed150babe7d7563498a0cb0556bb89e31220abcf303954c7`.
The installed test harness SHA-256 was
`be55f66bc1ba1a5ed04ab37d926b5fea73be420f3a2fac2e7eef23d6e0577329`.
Cleanup returned zero. Local results, plans, image histories and log files
are in `.qualification/lake-push-probe-20261231-145743-d8d15d50/`.
The raw `results.json` SHA-256 is
`ab514e793d93798296986970cb55165e1115ecfbd5a48e183c9e7a13de05d488`.

The separate native and explicit journaled lifecycle regression passed all
23 assertions on the same archive, and cleanup returned zero. Local results
are in `.qualification/lake-push-probe-20261231-145818-02f297cc/` with
`results.json` SHA-256
`9e32c83349ef25825dac6c9193e695a6425c3ce5f0ffa9267c599f6a51d58590`.

To reproduce, use the [stock lifecycle environment](stock-pg-lake.md#repeat-the-local-test)
with the archive identified above and run the installed reader fixture.

```sh
python3 tests/local_iceberg/managed_stock_reader.py --epochs 12
```

The installed test covers readers with short transactions and a local catalog.
Connection pool routing, maintenance while retaining older snapshots, external
catalogs and hosted deployment require separate evidence.

## Manual maintenance with retained snapshots

The same stock runtime passed 37 checks using
`python3 tests/local_iceberg/managed_stock_reader.py --epochs 6 --vacuum`.
With the two restricted readers still holding epoch 5, the native worker
published epoch 6. A separate connection ran `VACUUM` on both mirrors.
Each metadata location changed from version 6 to version 7. Plain and
prepared queries on the held snapshots still returned epoch 5 with full
pushdown on and off. Fresh transactions on both connections saw epoch 6.
This covers manual maintenance during a short hold. Snapshot expiry, file
removal, long-lived transactions and an external pool remain untested.

The [typed additions build](m4-development.md#typed-additions-and-streamed-replay)
was installed on the PostgreSQL 18.7 image recorded above. Cleanup returned
zero. Local results are in
`.qualification/lake-push-probe-20261231-150018-3b88c427/results.json`
with SHA-256 `520ddcc4ca6303c0a9ee55cdf28bccdac01b140c2f7e8ebdc29f02f08a445d7a`.

## Transaction pooling

Two persistent psql clients shared a single PostgreSQL backend through
PgBouncer 1.26.2 in transaction mode. SCRAM was configured on both pool
and reader connections. The reader login had database-specific defaults
of repeatable read and read only. With `server_reset_query_always=1` and
`DISCARD ALL`, fresh clients inherited both defaults. After the first
client set its default read-only flag to off, the second client received
read only, but the original client received read write when it returned.
The first run failed the assumption that every transaction inherits the
original role defaults. Database grants remain necessary for authorization.

The [revised fixture](../../tests/local_iceberg/managed_stock_pool.py)
recorded both outcomes and used explicit
`BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY` on every subsequent
checkout. Four publications each changed two mirrored tables. Readers
held their original epoch with full-query pushdown off, and the next
transaction observed the new epoch. All 41 checks passed. The test covers
one local PgBouncer configuration. Recheck behavior on the deployed pool.

Use the [stock environment](stock-pg-lake.md#repeat-the-local-test) with
the stock 18.7 image and [typed archive](m4-development.md#typed-additions-and-streamed-replay).
The pool listens only on loopback inside the disposable database network
namespace. The build used the configured Debian package repositories.
The installed pool image ID was
`sha256:e3ad1ca676d60b5167406c6a61226ac6200a9f0fffc5cc7f6f6a69e29374aed2`.
Record the version and image ID on a rebuild.

```sh
docker build -t lake-pgbouncer:reader-test - < tests/local_iceberg/Dockerfile.pgbouncer
LAKE_PGBOUNCER_IMAGE=lake-pgbouncer:reader-test python3 tests/local_iceberg/managed_stock_pool.py
```

Both projects cleaned up successfully. Local results under `.qualification/` follow.

| Case | Project | results.json SHA-256 |
| --- | --- | --- |
| Defaults only, failed | `lake-push-probe-20261231-150934-04e3063a` | `c8a5b37829d151e1581f942839394a240a37dbf299580d5c1371be4e1ec65233` |
| Explicit transactions | `lake-push-probe-20261231-151016-824870a6` | `f86d8cf35f9499cb7a5d794d278fc165e9dd2fdedf0250516902da1b418bf77f` |
