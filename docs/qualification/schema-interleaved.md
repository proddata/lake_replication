# Installed nullable append during interleaved streams

The [revised worker](#recheck-after-deferring-approval-until-commit) passed
both the interleaved and single-transaction cases. The initial results
below preserve the precommit restart that led to the change.

The [configured streaming fixture](../../tests/local_iceberg/managed_schema_interleaved.py)
passed 38 assertions on Linux ARM64 with PostgreSQL 18.6
(`18.6-1.pgdg12+2`), pg_lake 3.6 at upstream revision
`8180647d4535fdb1ed223f92f301ba6094a8ec3e`, and the local PostgreSQL catalog.
The exact PostgreSQL and pgduck image was
`sha256:abc7eef7530112fb537c99e683a3e102e48c6ec4ac9f7dce49584c6e24f1549b`.
The installer verified the ordered-projection prerequisite. The fresh archive
recorded source revision `d8c1bfd4a9bd7d03ceb0924c4f360661f6350b9d-dirty`
and SHA-256 `c4193a77bda42088cc3224947fa155e27ddd97391d6b3c4457de4bf8a0874544`.

## Distinct transactions

The subscription used administrator-configured streaming with 64 KiB of
logical decoding work memory. An earlier transaction inserted 2,048 rows
on a second bound table and remained open. Its spill exceeded 1 MiB.
A later transaction inserted and spilled 2,048 rows using the original
descriptor of the table under change, then committed. The application
appended nullable `varchar(12)` and `numeric(18,4)` columns while the
earlier stream remained open. The mirror immediately exposed both
columns with nulls in all 2,049 existing rows, and the control schema
retained the previous ordered descriptor.

A third transaction inserted and spilled 2,048 rows with the new
descriptor and filled the new fields on one existing row. The spill
inventory showed both open transactions, and their rows stayed pending
until their respective commits. The earlier transaction then inserted
one row using the new descriptor and committed. The three data commits
each produced one receipt and applied in three chunks.

| Boundary | Published LSN | Replay floor | Slot confirmed flush |
| --- | --- | --- | --- |
| Before first spill | `0/26A0668` | `0/26A0668` | `0/26A0668` |
| Old descriptor commit | `0/2B47E48` | `0/26A0668` | `0/26A0668` |
| After nullable append | `0/2B47E48` | `0/26A0668` | `0/26A0668` |
| New descriptor commit | `0/2D9FB38` | `0/26A0668` | `0/26A0668` |
| After earliest stream commits | `0/2DAEB18` | `0/2DAEB18` | `0/2DAEB18` |

Bidirectional `EXCEPT ALL` matched 4,098 rows on the altered table and
2,049 on the other table. The capture child remained in the same
generation, all spill claims were removed, and the explicit journaled
subscription continued publishing after the native subscription was dropped.

## Writes before and after DDL in one transaction

The `--same-xid` probe spilled an insert of 2,048 rows, appended a nullable
column to the same table in the open transaction, and inserted 1,024 rows
using the new column. The initial capture child exited before the source
committed with `frozen relation descriptor changed`. PostgreSQL had sent
the new descriptor while the append and its descriptor mapping were
still invisible to other sessions. Both catalogs hid the change, and
publication, replay and confirmed flush held at `0/26A7970`.

After source commit, a replacement child decoded from `0/26A7970` and
published all 3,072 changes in four chunks with one receipt. The source
and mirror matched exactly, and all three positions reached `0/2A30848`.
The probe failed its assertion that the original worker streams the new
shape while the transaction remains open.

The first attempt used 2,048 post-append rows and reproduced the descriptor
rejection. Subsequent replay exceeded the configured 4 MiB transaction
extent and the mirror did not catch up by the fixture deadline. The smaller
suffix isolated the descriptor rejection from the spill limit.

## Repeat the local test

Use the Docker context, MinIO images and archive environment variable
in the [local lifecycle procedure](stock-pg-lake.md#repeat-the-local-test).
Set `PUSH_PG_LAKE_IMAGE=lake-local-iceberg:pilot-fixture-36a4e99` and verify
the image ID above. Run
`python3 tests/local_iceberg/managed_schema_interleaved.py`. Add `--same-xid`
to reproduce the single-transaction result.

The passing run is retained locally under
`.qualification/lake-push-probe-20261231-151016-83785328/`.
Its raw `results.json` SHA-256 is
`6c7f27dff6f3ed0c24ea792035e3378b637c83ca5fff4226af92817ab406f9a2`.
The first setup attempt disabled capture before the snapshot receipt
received feedback and timed out waiting for equality. The fixture now
waits for initial feedback before disabling capture to configure streaming.
The first attempt's evidence is under
`.qualification/lake-push-probe-20261231-150903-4f23dfec/` with
`results.json` SHA-256
`e08eb31e533be35dbc8004adbd8950377c3375cac91eb08d964bf88370099c5d`.

The within-extent `--same-xid` run is retained under
`.qualification/lake-push-probe-20261231-151209-1473cf9d/` with
`results.json` SHA-256
`73c101f694a45b446917827cbf311ccd6a0d66b7164217da4a32a02cdb20d3cd`.
The extent-limited attempt is under
`.qualification/lake-push-probe-20261231-151046-6be6cf81/` with
`results.json` SHA-256
`04bf5ec0530ff653e3c335e7677884722435270c9eff28b9019ae19b85db72f2`.
All four runs removed their Compose volumes successfully.

## Recheck after deferring approval until commit

The revised worker buffered rows on both sides of the append while the
source transaction was still open. A pending descriptor can only extend
the current mapping of an additive subscription. The worker requires an
exact recorded descriptor after the commit message and before publication.
Rust tests cover rejection without publication, isolation across streams,
top-level abort and subtransaction rollback.

The same capture worker streamed all 3,072 rows in the single-XID test.
Feedback, receipt and replay floor remained at `0/26A4170` until commit.
One four-chunk publication brought them to `0/2A30128`, with exact rows.
The separate interleaving case also passed. The configured 4 MiB extent
still bounds this test. The earlier oversized case remains outside it.

The new Linux ARM64 development archive from
`d8c1bfd4a9bd7d03ceb0924c4f360661f6350b9d-dirty` had SHA-256
`e1eeb7842054d0d21d424a2389de426c7256ad440d499df9a133bc7d7ec9ee14`.
Streaming used the ordered projection runtime above. The ordinary typed
regression used the [stock runtime](stock-pg-lake.md). All listed projects
cleaned up successfully.

| Case | Checks | Local project under `.qualification/` | results.json SHA-256 |
| --- | ---: | --- | --- |
| Single XID | 22 | `lake-push-probe-20261231-151554-0318d0db` | `8ccf6416014a561ab3d1b1676fdc0052254bfe264316ac8058d793ec1f7ae4c4` |
| Interleaved transactions | 38 | `lake-push-probe-20261231-151554-5e742397` | `e112de2b8c764589f56a6b2b3eead69ff2c3658e8c187b9cb6f0593927025225` |
| Stock additive | 57 | `lake-push-probe-20261231-151554-1b63890b` | `c1b4b9b30af844c8ef2a81af95f1dd1f6c9b9a5510d175e1217bcf05da352d17` |
| Strict native lifecycle | 22 | `lake-push-probe-20261231-151711-0cc92b31` | `41fbaed06487fc6efb5cade9085168bb872f7000c043c6113fbbbb97514a49ff` |
| Active two-table DDL | 34 | `lake-push-probe-20261231-151711-66616763` | `ec0624bc7c71c22090b8356beaff6890d0be3d7335ea081943917519595d938f` |
| Streamed replay after exit | 28 | `lake-push-probe-20261231-151711-e58b799d` | `2ea5cd6c0afe45be2236127b86115ba42b284f0006e792c974d28a6b894d6d02` |
