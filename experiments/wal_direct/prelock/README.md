# Native publication lock experiment

This child image exposes a private, superuser-only SQL bridge to the pinned
native `LockTableForUpdate` function. It uses the existing native lock identity
and transaction lifetime. It does not reproduce the internal advisory key in
SQL or change native compaction/INSERT behavior globally.

The optional SQL wrapper acquires locks for the complete frozen target mapping
in OID order before applying any changes. This includes every mapped target
before the first streamed chunk, even if that chunk only mentions one table.
The existing target eligibility/DDL guard runs before these locks; normal
schema checks and complete change ordering still run in the original apply
function. Locks persist until publication COMMIT or rollback. Deadlock retry
remains enabled for other conflicts.

Build the isolated runtime:

```sh
docker build -f experiments/wal_direct/prelock/Dockerfile \
  -t lake-local-iceberg:wal-direct-prelock-v14 .
```

Select this image and the pinned storage images from the direct recovery report.
Set `WAL_DIRECT_PRELOCK=1` to install the wrapper in a private fixture, then run:

```sh
make local-iceberg-wal-direct-prelock-test
python3 tests/local_iceberg/wal_direct_maintenance.py --transactions 1200 --interval .125
```

The environment flag belongs to the test harness. It does not enable a
production subscription mode. Installing the wrapper against a runtime without
the native bridge fails; no fallback silently runs without coordination. The
runtime marker records source/library hashes and each fixture retains it.
The script refuses an unrecognized native source hash. The vendor checkout,
release prerequisite patchset and normal direct SQL install remain unchanged.

This adds serialization against native compaction before publication writes.
It can move or lengthen lock waits and does not guarantee lower CPU/latency.
A fixed mapping does not establish lock-order compatibility with arbitrary
external writers. Native rebuild/upgrade compatibility, managed ownership,
production privileges and general DDL remain separate work.
# Managed selective prelock

The managed fixture enables the existing pg_lake class-101 bridge in a disposable subscription scope. The owner-only wrapper checks the authenticated generation and frozen target ownership. It acquires native update locks in target OID order before the first write for targets with effective UPDATE or DELETE changes. INSERT-only payloads use the ordinary path. TRUNCATE batches retain their ordinary relation-lock order. Grouped publication takes these locks after planning and selects from the planned effects, which can fold some updates into inserts.

Build the pinned managed runtime and run the rollback fixture with a matching signed opt-in archive.

~~~sh
docker build -f experiments/wal_direct/prelock/Dockerfile.managed \
  -t lake-local-iceberg:managed-prelock .
export PUSH_PG_LAKE_IMAGE=lake-local-iceberg:managed-prelock
python3 tests/local_iceberg/managed_native_prelock.py --prelock --contention-check
~~~

On an exclusive benchmark host, run the ordered control and then the opt-in arm, and repeat in reverse order. The default workload offers 7,200 transactions at 8/s with native maintenance every 20 seconds and the original 90-second drain. The fixture records class-101 ownership and elapsed waits from periodic samples, along with application latency, CPU, memory, backlog, drain, file counts and maintenance. Short waits between samples can be missed.

~~~sh
python3 tests/local_iceberg/managed_native_prelock.py
python3 tests/local_iceberg/managed_native_prelock.py --prelock
~~~

INSERT can update metadata before a later UPDATE or DELETE requests class 101 in an ordered mixed batch. Compaction takes that lock before rewriting files and publishing metadata. The historical incident established the two wait edges, while the specific object behind the transaction wait remains unknown. This experiment addresses that order for the selected targets. It can still hold the lock longer once acquired. Retain bounded whole-publication retries and keep the experiment opt-in pending sustained drain evidence.
