# Concurrent nullable appends and storage failure

The [installed fixture](../../tests/local_iceberg/managed_schema_contention.py)
exercises one source heap and its Iceberg mirror in the same PostgreSQL
database. The source owner runs the migrations at READ COMMITTED. The native
subscription opts into additive evolution, completes its initial copy and
CDC checks, then stops while the migration and storage cases run. An explicit
journaled subscription runs in the same database and publishes again after
native teardown. The corrected run passed 43 assertions and removed the
disposable project's volumes.

## Runtime

- PostgreSQL 18.6 (`18.6-1.pgdg12+2`) and pg_lake 3.6 ran on Linux ARM64.
  PostgreSQL and pgduck used the cached test image
  `sha256:abc7eef7530112fb537c99e683a3e102e48c6ec4ac9f7dce49584c6e24f1549b`.
  The fixture checked the running image IDs and the ordered-projection
  prerequisite marker against the archive, including the two library hashes.
  The pg_lake upstream revision was
  `8180647d4535fdb1ed223f92f301ba6094a8ec3e`.
- The fresh development archive records
  `d8c1bfd4a9bd7d03ceb0924c4f360661f6350b9d-dirty` as its source revision. Its
  SHA-256 was `bc81c7e84d4a6fd3ed150babe7d7563498a0cb0556bb89e31220abcf303954c7`.
  The installer verifies the archive payload and the fixture compares the
  installed extension and worker files with that payload.
- The fixture uses the local PostgreSQL Iceberg catalog and the two pinned
  MinIO images listed in the [storage setup](stock-pg-lake.md#repeat-the-local-test).

## Observed results

- A mirror reader holding an AccessShareLock caused the source owner's
  nullable append to hit the 500 ms lock timeout with SQLSTATE `55P03`.
  Both catalogs and the descriptor history retained their original state.
- One source owner session held its nullable append open while another tried
  to add a different column. PostgreSQL reported the second session waiting
  on the first session's source AccessExclusiveLock. A third session saw
  neither the in-flight column nor the new descriptor. After both commits,
  both catalogs included both additions and the subscription retained the
  exact prior column lists. The publication receipt, replay position and slot
  feedback were unchanged.
- MinIO stopped while the native subscription was paused. A heap insert
  committed during the outage. The subsequent source append failed with
  SQLSTATE `08006` on an HTTP PUT for Iceberg metadata in 0.86 seconds.
  Both catalogs, the mapping, the history, the local Iceberg metadata
  pointers and the WAL positions matched the pre-failure values. Restarting
  MinIO allowed the same append to commit. The receipt and slot positions
  stayed fixed until CDC resumed.
- With CDC re-enabled, rows from all four descriptor versions reached the
  mirror with the expected values and nulls. The source and mirror matched,
  and the publication receipt, replay floor and confirmed flush agreed at
  `0/2726F18`. The journaled subscription subsequently published a new
  row after the native subscription was dropped.

This probe covers two migrations on one table, a mirror reader and a stopped
native subscription with queued WAL. Cross-table lock cycles, migration
races with active native publication, external object cleanup, and hosted
runtimes need separate evidence.

The corrected run's raw results are retained locally at
`.qualification/lake-push-probe-20261231-145940-bbf35834/results.json`
(SHA-256 `66b7b55a1074d12db5ee1254f627a88bf4e6ac8e58d01058f95ea7bb156155a0`).

The first run stopped at the fault assertion after pgduck reported the
expected storage write failure. The test looked for an `s3://` URI in an
error that displayed the HTTP endpoint. The corrected assertion checks the
SQLSTATE and the HTTP PUT on the Iceberg path. The first project's cleanup
returned zero. Its raw results are retained locally at
`.qualification/lake-push-probe-20261231-145756-8315abee/results.json`
(SHA-256 `30981aa9f88b83f683bca591bbe0f3dccb158749fe5b3835df9038962aed828c`).

## Repeat the test

Set the Docker context and the two storage image variables as in the
[storage setup](stock-pg-lake.md#repeat-the-local-test). Set
`PUSH_PG_LAKE_IMAGE` to the ordered-projection test image and
`LAKE_MANAGED_NATIVE_ARCHIVE` to the matching development archive. Leave
`LAKE_PILOT_RUNTIME_IMAGE_ID` unset for a development archive. The test uses a
disposable Compose project and removes its volumes.

```sh
docker image inspect --format '{{.Id}}' "$PUSH_PG_LAKE_IMAGE"
python3 tests/local_iceberg/managed_schema_contention.py
```

## Cross-table appends with active CDC

The [active fixture](../../tests/local_iceberg/managed_schema_active.py)
kept one native subscription running over two source heaps and their
Iceberg mirrors. It passed 34 assertions, including exact rows on both
mirrors and an explicit journaled subscription that published after native
teardown. The disposable project's volume cleanup returned zero.

Two cases used separate source owner sessions at READ COMMITTED.

- With a nullable append open on the first heap, a transaction committed
  an insert to the other heap. PostgreSQL reported the native publisher
  waiting for an AccessShareLock on the first heap. The receipt, replay
  floor and slot feedback stayed at `0/26A1D38` while the publisher waited,
  and both mappings appeared unchanged from another session. Committing
  the migration released the publisher. The worker published both commits
  once, including an old-shape insert with a null in the added column and
  a new-shape insert with its supplied value. All three WAL positions
  converged at `0/26B3B78` with the original sender.
- Two DDL-only transactions appended columns to the same two heaps in
  opposite table orders. The fixture observed both AccessExclusiveLock
  waits and PostgreSQL chose one victim with SQLSTATE `40P01`. The victim's
  column disappeared from both heap and both mirror catalogs. Both mappings
  kept only the survivor's descriptor additions. The receipt, replay floor
  and slot feedback stayed at `0/26B3B78`. Retrying the victim using a
  consistent table order added one descriptor per table. The retry also
  updated and deleted source rows and inserted one peer row. The mirrors
  matched both heaps and the fixture's explicit expected rows. The retry's
  single commit advanced all three WAL positions to `0/272A580`, with the
  same sender throughout.

This run used the PostgreSQL, pg_lake and image versions listed above,
with a separately built development archive. Its source revision was
`d8c1bfd4a9bd7d03ceb0924c4f360661f6350b9d-dirty` and its SHA-256 was
`c4193a77bda42088cc3224947fa155e27ddd97391d6b3c4457de4bf8a0874544`.
Sustained migration contention, external object cleanup and hosted
qualification remain open.

With the [same Docker and archive settings](#repeat-the-test), run:

```sh
python3 tests/local_iceberg/managed_schema_active.py
```

The local raw results are retained at
`.qualification/lake-push-probe-20261231-150908-695c0ef7/results.json`
(SHA-256 `5aa6806f077db6a33221f32047d73134266eaaa77b5630a44d6e48ddb857b782`).
