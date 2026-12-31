# Retained readers through Iceberg maintenance on stock pg_lake

A local stock pg_lake 3.6 fixture tested two PostgreSQL
`REPEATABLE READ READ ONLY` transactions through Iceberg snapshot
expiration, compaction and physical file cleanup. The first reader opened
the old mirror before maintenance. The second reader pinned the same old
PostgreSQL snapshot on the source heap and opened the mirror after
expiration. Both used a restricted login with full-query pushdown off.
The pgduck file cache was disabled. [Fixture](../../tests/local_iceberg/managed_stock_expiry.py)

## Default orphan-file retention

With the VACUUM session's Iceberg snapshot age reduced to one second, both
original snapshot IDs disappeared from the current metadata. VACUUM
combined the two replacement data files into one and queued both original
Parquet files for deletion. The ten-day orphan-file retention kept those
objects in MinIO. Both retained readers returned the exact original two rows.

The fixture held the catalog row for mirror `a` and observed VACUUM waiting
on that lock. While VACUUM waited, an independent native direct transaction
published an insert into mirror `b`. The fixture released the lock and
VACUUM completed. This establishes overlap with an active maintenance
command on a different mirror table.

After both readers committed, a second VACUUM with zero orphan-file
retention removed both original objects. MinIO still listed the compacted
replacement object. A subsequent source insert reached the maintained mirror,
both mirrors matched their heaps, and the published, replay and confirmed
flush positions agreed at `0/23F4698`. The run passed 32 assertions.

## Zero orphan-file retention while readers are open

A fresh project repeated the publication and expiration steps. Both readers
returned the exact old rows after snapshot expiration. While both transactions
were still open, a second VACUUM set orphan-file retention to zero and removed
both original Parquet objects. Each reader's next query failed with SQLSTATE
`0A000` and HTTP 404 for one of those objects. The stock cleanup path allowed
physical deletion of objects still needed by the two PostgreSQL snapshots.

MinIO still listed the compacted replacement object. After the reader sessions
closed, native direct published another insert, both mirrors matched their
heaps and the published, replay and confirmed flush positions agreed at
`0/23F3C50`. The run completed 32 passing assertions and exited with one
failed retained-reader assertion. The result covers this local configuration
with deliberately shortened retention and uncached reads.

## Runtime and repetition

The runs used PostgreSQL 18.7 (`18.7-1.pgdg12+5`) on Linux ARM64, the local
PostgreSQL Iceberg catalog and local MinIO. PostgreSQL and pgduck used image
`sha256:d5f67045b1fa693a6e9d72f0d2218b3922390a5888cc7adc2d5021bed29929d1`.
The installer preserved the stock pg_lake libraries at upstream revision
`8180647d4535fdb1ed223f92f301ba6094a8ec3e`. The development archive reported
`d8c1bfd4a9bd7d03ceb0924c4f360661f6350b9d-dirty` and had SHA-256
`c4193a77bda42088cc3224947fa155e27ddd97391d6b3c4457de4bf8a0874544`.

Use the Docker context and image variables from the local stock lifecycle
fixture and select the archive identified above. The two commands start
separate Compose projects, use their own storage and remove their volumes
on exit. [Environment setup](stock-pg-lake.md#repeat-the-local-test)

```sh
python3 tests/local_iceberg/managed_stock_expiry.py
python3 tests/local_iceberg/managed_stock_expiry.py --delete-while-held
```

The evidence under `.qualification/lake-push-probe-20261231-150910-98e4e506/`
records both old paths, the current snapshot IDs, queue observations,
verbose VACUUM output and the matching final positions. The control project's
cleanup returned zero. The raw `results.json` SHA-256 is
`71dc62b6f5d13cfc96c09f43bedcbb14d7966c63fa802ffaee92d786916608bb`.

The zero-retention case is retained under
`.qualification/lake-push-probe-20261231-150944-47a1a574/` with both
reader errors and the post-cleanup publication result. Its project cleanup
returned zero. The raw `results.json` SHA-256 is
`4222f082d30e11d844c7628d0376b54b2f1316e40cf45713160154fc01a42aca`.

## Manual retention check

The [psql diagnostic](../../deploy/pg_lake/check-reader-retention.sql)
checks the effective maintenance session against an explicit reader lifetime
budget. With a 90-second budget the stock default and 91 seconds passed.
90 seconds and zero seconds stopped psql before the next statement.
A zero reader budget also stopped execution. This is an optional preflight
for manual maintenance. It does not control other cleanup paths.

The [repeat run](../../tests/local_iceberg/managed_stock_expiry.py)
passed 37 assertions on the same archive and stock runtime. Cleanup
returned zero. Results are in
`.qualification/lake-push-probe-20261231-151250-272903b5/results.json`
with SHA-256 `fd0c1605f398e38d2c8c6f9f18a051b62e50faafde76d9120a8dc79c1dd0b41e`.
