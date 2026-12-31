# Nullable append during an object-storage outage with active CDC

The [installed fixture](../../tests/local_iceberg/managed_schema_outage.py)
passed 32 assertions on one PostgreSQL primary with a local Iceberg catalog.
A native subscription opted into additive schema evolution and stayed enabled
throughout the outage and recovery. An explicit journaled subscription
ran alongside it.

## Observed results

The native worker completed its initial copy and published an update before
the fixture stopped MinIO. A source insert committed during the outage.
The source owner then inserted another row and tried to append a nullable
column in the same transaction. The Iceberg metadata HTTP PUT failed with
SQLSTATE `08006` after 0.84 seconds. PostgreSQL rolled back the source
insert and the append. The source and mirror catalogs, mapping, descriptor
history and local Iceberg metadata pointers matched their pre-outage state.

Native CDC recorded one failure. The full publication receipt remained
unchanged, slot history stayed healthy, and the receipt, replay floor and
confirmed flush remained at `0/269F9D8`. The journaled worker durably staged
its own source transaction and its slot confirmed `0/26A8748` while journal
publication remained at `0/25E6858`.

After MinIO restarted, the native worker drained the retained source
transaction in the original generation. Receipt, replay floor and confirmed
flush converged at `0/26A8680`. Both journaled mirrors matched their source
tables and the journal publisher caught up to `0/26A8748`.

The source owner retried the append after the backlog drained. The retry
inserted an old-shape row before the append and a new-shape row after it,
updated the new column on an existing row and deleted another row.
The worker published the transaction once. The mapping matched both
catalogs and retained the exact old descriptor. The mirror had the expected
rows and nulls, and the three native WAL positions reached `0/26BA980`.
The monitor reported healthy status. Dropping the native subscription
preserved the mirror, and the journaled subscription published again.

This run covers a short outage of the entire local object-storage service
during ordinary CDC. It models disappearance of the storage hostname
from the Compose network. Prolonged outages, streamed migration replay,
external object cleanup and hosted environments need separate qualification.

## Runtime and repetition

PostgreSQL 18.6 (`18.6-1.pgdg12+2`) and pg_lake 3.6 ran on Linux ARM64.
PostgreSQL and pgduck used image
`sha256:abc7eef7530112fb537c99e683a3e102e48c6ec4ac9f7dce49584c6e24f1549b`.
The pg_lake upstream revision was `8180647d4535fdb1ed223f92f301ba6094a8ec3e`.
The ordered-projection prerequisite manifest, patch and installed library
hashes matched the archive and runtime marker. The fresh development archive
recorded `d8c1bfd4a9bd7d03ceb0924c4f360661f6350b9d-dirty` as its source
revision and had SHA-256
`e1eeb7842054d0d21d424a2389de426c7256ad440d499df9a133bc7d7ec9ee14`.
The fixture compared the installed extension and worker files with the archive
payload.

Use the Docker context and pinned MinIO image variables in the
[storage setup](stock-pg-lake.md#repeat-the-local-test). Set
`PUSH_PG_LAKE_IMAGE=lake-local-iceberg:pilot-fixture-36a4e99` and
`LAKE_MANAGED_NATIVE_ARCHIVE` to the development archive. Leave
`LAKE_PILOT_RUNTIME_IMAGE_ID` unset. The fixture starts a disposable
Compose project and removes its volumes.

```sh
docker image inspect --format '{{.Id}}' "$PUSH_PG_LAKE_IMAGE"
python3 tests/local_iceberg/managed_schema_outage.py
```

The run's local results are in
`.qualification/lake-push-probe-20261231-152559-1aec0c09/results.json`
(SHA-256 `99689b06b213c2725908b473ff3a23f6ba5e2d92d3a3d12a45643060be941c0a`).
Cleanup returned zero.
