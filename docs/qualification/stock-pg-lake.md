# Local publication lifecycle on stock pg_lake

The [installed lifecycle fixture](../../tests/local_iceberg/managed_stock_pg_lake.py)
passed 23 assertions on Linux ARM64 with PostgreSQL 18.7
(`18.7-1.pgdg12+5`), pg_lake 3.6, a local PostgreSQL Iceberg catalog, and
MinIO. PostgreSQL and pgduck used the cached PoC image
`sha256:d5f67045b1fa693a6e9d72f0d2218b3922390a5888cc7adc2d5021bed29929d1`.
Its build history identifies upstream pg_lake revision
`8180647d4535fdb1ed223f92f301ba6094a8ec3e` and the upstream build steps.
The on-image pg_lake checkout matched that clean revision, the repository
patchset marker was absent, and all five installed pg_lake shared libraries
had identical hashes before and after the archive installation.

The fresh-only archive was built from committed source
`d8c1bfd4a9bd7d03ceb0924c4f360661f6350b9d`. Its SHA-256 was
`6144f2f63d0c43d30eac3e1ccb821ea4e26173c5f47de7d1412b1447ffdfc761`.
The cached PoC image contained a source-built lake_replication payload. The
fixture masked the inherited database initialization scripts and removed
that payload, including the LLVM bitcode, from its disposable PostgreSQL
container. It checked that no
lake_replication extension was available, created pg_lake and dblink,
then ran the archive installer and verified the installed worker binaries,
shared library, control file and SQL against the archive. It created the
lake_replication SQL extension in the fresh database. The install command
used the default checksum verification and omitted the optional patched
`--verify-profile` flag.

## Observed lifecycle

- Omitting `lake_publication_mode` selected native direct. A populated
  initial copy matched the source heap, and subsequent insert, update and
  delete changes reached the mirror.
- Disabling the subscription preserved the published rows while a new
  source change accumulated. Enabling it applied that change. The
  supervisor also replaced a terminated native worker and caught up.
- With both modes active, one source transaction changed a native table
  and a journaled table. Both mirrors reached exact heap equality and
  all three mirror relations used the `pg_lake_iceberg` foreign server.
  The native receipt, replay floor and confirmed flush matched at
  `0/23FE8C8`.
- Dropping the native subscription released its slot and control state
  and kept the Iceberg rows. The explicit journaled subscription applied
  a subsequent source transaction.

The fixture compares rows at a quiet source boundary. A separate concurrent
reader probe observed mixed publication epochs in READ COMMITTED statements
with separate foreign scans. [Reader results](stock-reader.md)

Manifest cleanup under failures, sustained load and hosted qualification
are outside this run. The
[runtime prerequisite](../../deploy/install/COMPATIBILITY.md) and
[release gates](../roadmap/release.md) document the applicable profiles and
qualification requirements.

## Repeat the local test

Build the fresh archive with the [bundle build script](../../deploy/install/build-bundle.sh)
and select a stock image from [the PoC prerequisite build](../../deploy/poc/Dockerfile).
The local image tag can move. Compare its ID to the one above to reproduce
the same runtime, or record the new image separately. Load the two storage
images before running the fixture. It starts an isolated Compose project
without pulling images or publishing host ports and removes the project's
volumes after the test.

```sh
export DOCKER_CONTEXT=desktop-linux
export PUSH_PG_LAKE_IMAGE=lake-replication-poc:8180647-pg18
export PUSH_STORAGE_IMAGE=quay.io/minio/minio@sha256:a1ea29fa28355559ef137d71fc570e508a214ec84ff8083e39bc5428980b015e
export PUSH_STORAGE_INIT_IMAGE=quay.io/minio/mc@sha256:aead63c77f9db9107f1696fb08ecb0faeda23729cde94b0f663edf4fe09728e3
export LAKE_MANAGED_NATIVE_ARCHIVE=/path/to/lake_replication-0.1.0-beta.5.tar.gz
unset LAKE_PILOT_RUNTIME_IMAGE_ID
docker image inspect --format '{{.Id}}' "$PUSH_PG_LAKE_IMAGE"
python3 tests/local_iceberg/managed_stock_pg_lake.py
```

The run is retained locally under
`.qualification/lake-push-probe-20261231-145233-df5a261f/`. Cleanup
returned zero. The fixture records source inputs, image history, archive
and library hashes, and container logs. The raw `results.json` SHA-256 is
`fe0821bf2ebe9affb9cbed2025650f006936a0dc926d21ab16e75d6878ac65d1`.
