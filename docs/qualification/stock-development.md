# Stock and patched development checks on 31 December 2026

**Development decision.** A fresh PostgreSQL 18 instance with stock pg_lake
3.6 and a local Iceberg catalog is ready for bounded development testing.
Use [short, read-only repeatable-read transactions](../guides/managed-direct.md#stock-pg_lake-development-option)
and retain old files beyond the maximum reader lifetime. Automatic schema
evolution remains opt-in and covers [eligible nullable additions](../guides/managed-direct.md#add-nullable-columns-in-development).

The two runs below used different archives. The first covers installation,
publication and cleanup. The [follow-up](#recovery-and-live-reader-monitoring)
covers crashes, interrupted streaming and live reader monitoring. Both used
local infrastructure. Hosted Aiven and [production qualification](../roadmap/release.md)
remain open.

## Installation and publication

Seven disposable Linux ARM64 projects passed 253 assertions on one fresh
beta.5 archive. All seven reported successful cleanup. The archive records
`d8c1bfd4a9bd7d03ceb0924c4f360661f6350b9d-dirty`. Its SHA-256 is
`07b9ef1fcbe3dd7f5484b65c24d84c119a9294cf6406049061551a6b7f98493d`.

## What passed

- The stock installer checked the seven pg_lake 3.6 modules. The fixture
  separately checked the upstream checkout, runtime image and installed
  libraries. The installer alone cannot establish provenance.
- A non-superuser with CREATEROLE and ADMIN OPTION on a dedicated reader
  configured database defaults through the packaged SQL. A new connection
  verified a 60-second timeout, repeatable-read isolation, read-only mode and
  mirror access. A column writer, disabled timeout, wrong login and mismatched
  timeout were rejected.
- The monitoring login with lake_replication_admin membership observed
  864000 seconds of orphan retention. A 90-second budget passed and an
  equal budget produced critical exit 2. Two PgBouncer 1.26.2 clients shared
  one backend across four publications with explicit read-only repeatable-read
  transactions. [Snapshot expiry](stock-expiry.md) preserved old reads before
  cleanup. [Earlier forced deletion](stock-expiry.md) caused missing files.
- A [short storage outage](schema-outage.md) rolled back a nullable append
  on both runtimes. Native feedback held while journaled capture staged
  changes. Recovery drained the backlog in the original generation. Retrying
  the append published exactly once with the expected rows.
- The patched stream test covered old and new descriptors in one transaction.
  The safety fixture checked stale generations and access to credentials and
  targets. It ran on the patched image with plain installation. Both other
  patched tests selected the ordered-projection profile.

These checks use a local PostgreSQL catalog and MinIO. They leave hosted
authentication, provider permissions, prolonged outages, maintenance policy
and release qualification open. Stock READ COMMITTED readers can observe
[mixed versions](stock-reader.md).

## Reproduce

Use the [storage and archive environment](stock-pg-lake.md#repeat-the-local-test)
with pg_lake revision `8180647d4535fdb1ed223f92f301ba6094a8ec3e`. The stock
PostgreSQL 18.7 image was `sha256:d5f67045b1fa693a6e9d72f0d2218b3922390a5888cc7adc2d5021bed29929d1`.
The patched PostgreSQL 18.6 image was `sha256:abc7eef7530112fb537c99e683a3e102e48c6ec4ac9f7dce49584c6e24f1549b`.
PgBouncer used `sha256:e3ad1ca676d60b5167406c6a61226ac6200a9f0fffc5cc7f6f6a69e29374aed2`.

~~~sh
docker build -t lake-pgbouncer:reader-test - < tests/local_iceberg/Dockerfile.pgbouncer
export LAKE_PGBOUNCER_IMAGE=lake-pgbouncer:reader-test
make -j2 test-installed-stock

export PUSH_PG_LAKE_IMAGE=lake-local-iceberg:pilot-fixture-36a4e99
python3 tests/local_iceberg/managed_schema_outage.py
python3 tests/local_iceberg/managed_schema_interleaved.py --same-xid
python3 tests/local_iceberg/managed_native_safety.py
~~~

Local results are under `.qualification/lake-push-probe-20261231-<run>/results.json`.

| Fixture | Checks | Run | Results SHA-256 |
| --- | ---: | --- | --- |
| Stock nullable additions and both modes | 57 | `152845-16eedc36` | `d8bc0b8fa7c815a5b347cee82e7245f785907a41a0b82cbff67dc73928bf5636` |
| Stock reader setup, monitoring and pooling | 52 | `152905-c3e32cbc` | `d81e8a6064b8afd7f81b290aa39d90276aa38c502fe2cfaee513133b534810ce` |
| Stock snapshot expiry and cleanup | 37 | `153002-5ea9c119` | `0d334a9c86ffa5a4b52ebf5704c99c85708a18f3103efa2fad0056ab95f4c27d` |
| Stock outage and retry | 31 | `152942-51113c18` | `ee1dfa91362f654043fc22b480308581d94c5701f96d7710697848d34e320179` |
| Patched outage and retry | 32 | `152847-9cb0c7f2` | `414865a9973baf2ef68aaabf1e6732ed0f1e35332aa44dbd8e03ca8dd91fd7a8` |
| Patched streamed append in one transaction | 22 | `152845-0700850e` | `cb4628a506f747d7d1844463980616b52b269e5d2c67d53488e530e4e36f370f` |
| Patched generation and credential isolation | 22 | `153002-a4af4b2b` | `d2f03dfb5a0ea9238fdd5e42f1de18959c3c4467b35791347922bcd876f2a53e` |

## Recovery and live reader monitoring

A follow-up archive from the same dirty revision had SHA-256
`1e66e1d3ac58c033f3b28d2fe6608cbec3bcc58070d417e0937f0364e51560ac`.
A second build on the same machine using cached Docker layers produced
byte-identical output. Clean builds on independent builders remain unverified.
The runtime image IDs, local catalog and storage configuration were unchanged.

- **Reader monitoring.** On stock pg_lake the bundled monitor reported unknown
  for a missing reader and for a connected reader whose activity was hidden.
  With statistics visibility it counted one idle transaction, reported critical
  after the one-second test budget and recovered after commit. The fixture
  temporarily granted `pg_read_all_stats` to the disposable monitor. Operators
  should use an existing authorized monitoring account. The check samples
  client connections for one login in one database.
- **Backend crashes and PostgreSQL restart.** The [crash fixture](../../tests/local_iceberg/managed_schema_crash.py)
  paused native publication before killing the application backend on either
  side of commit. Uncommitted changes rolled back. The committed mapping,
  descriptor history and Iceberg metadata survived the second crash and a
  PostgreSQL restart. Three queued commits published once after resume.
  Journaled publication caught up after each interruption.
- **Interrupted streaming.** The [interleaved test](../../tests/local_iceberg/managed_schema_interleaved.py)
  left an earlier transaction open as two later transactions published on
  opposite sides of a nullable column addition. The test terminated capture
  while the earlier transaction still held back WAL feedback. The replacement
  decoded from the replay floor and rebuilt the pending spill without repeating
  the two published commits. The final counters showed three commits and three
  publications, both mirrors matched their sources and the journaled subscription
  continued publishing.

Repeat the focused checks with the stock environment and PgBouncer image
above. Each crash test runs inside a separate disposable Compose project.

~~~sh
make -j2 test-installed-stock-recovery test-installed-stock-pool
export PUSH_PG_LAKE_IMAGE=lake-local-iceberg:pilot-fixture-36a4e99
python3 tests/local_iceberg/managed_schema_interleaved.py --interrupt
python3 tests/local_iceberg/managed_schema_crash.py
~~~

Pass the paths printed by the fixtures to the
[development matrix checker](../../tests/qualification/check_development_matrix.py).
Use one `results.json` per project. It checks recorded outcomes, assertion
values, cleanup, archive identity and installed worker and extension hashes.
It reports the image IDs and installer profiles. Review them against the
intended test plan. Set each variable below to a fixture's evidence directory.

~~~sh
python3 tests/qualification/check_development_matrix.py \
  "$LAKE_MANAGED_NATIVE_ARCHIVE" "$pool/results.json" \
  "$stock_stream/results.json" "$stock_crash/results.json" \
  "$patched_stream/results.json" "$patched_crash/results.json"
~~~

All five projects passed 274 assertions in total and cleaned up successfully.
The run IDs use the local results path above.

| Fixture | Profile | Checks | Run | Results SHA-256 |
| --- | --- | ---: | --- | --- |
| Reader activity and pooling | stock | 68 | `153403-6342f832` | `7ccb2612be82e93c89ccd1d1f2e1c9e642c7e3cb950aca9f7e8fc83c5a24c851` |
| Interrupted streaming | ordered-projection | 43 | `153441-18ceec16` | `403f323d298859e49a917bf0ee6beb8cab09475d8a8daef28e4bacb85e793b7c` |
| Interrupted streaming | stock | 44 | `153513-f33f37bc` | `3fde0b5654714f421249298d0228273e66f7d2005b8960c6503e2d9bc9ab9de3` |
| Backend crashes and restart | ordered-projection | 59 | `153610-a2bbe9d6` | `4483880e6634f47913351b73c54aafd42cbbd02a43847caf76750499129eb403` |
| Backend crashes and restart | stock | 60 | `153610-b9fd7c12` | `cb115ebb7d05de7205f64914cd020c59c0ea9f2a590679d66be1c999ce3b5420` |
