# Installable ordered projection on 36a4e99

Candidate 36a4e99 packages an optional pg_lake prerequisite profile for the
pinned 8180647d4535fdb1ed223f92f301ba6094a8ec3e source. It incorporates the
previously tested file-statistics projection for eligible internal Iceberg
result scans and preserves the native update lock, file-row locks, both pruning
passes and the reader statement snapshot. Other scans retain the full loader.
The new profile is selected at installation, and the registered boolean is
selected separately for a dedicated ordered publisher login. The installer
defaults to v2 and the projection setting defaults to off. [Install the projection profile](../../deploy/pg_lake/README.md#install-the-ordered-projection-candidate)

## Source and runtime

The clean signed candidate built one fresh ARM64 install archive. The runtime
was built directly from its packaged prerequisite directory, over a disposable
PostgreSQL 18.6 image with the pinned pg_lake source and the old replication
program files removed. Both pg_lake modules rebuilt together. The local
Compose fixture used a child image that installed the exact archive before
starting the database. The remote journaled fixture used the clean runtime
and archive-only destination Dockerfile with its preinstalled-file guard.
The compact evidence records paired library, extension and program hashes,
full archive and image identities, and per-run digests. [Local evidence](../evidence/2026-12-20-managed-ordered-projection-installable.json)

## Installed matrix

The native fixtures verify the signed checkout, matching archive revision and
checksum, runtime image IDs, packaged manifest, patch, paired library hashes and
pg_config identity. The ordered reader smoke confirmed the registered setting
for the publisher and its default off on the reader. The smoke published 320
source commits, matched exact rows, and drained in 2.35 seconds.

The installed matrix passed 724 recorded assertions across 17 local fixtures
and one remote journaled fixture. Every run reported successful cleanup and
left no project containers, networks or volumes. The separate first smoke
passed another 49 assertions.

| Installed scope | Outcome |
| --- | --- |
| Native lifecycle, ordered publication and grouped commit-before-feedback recovery | Passed |
| Missing and invalidated history with explicit rebuild, oversized transaction | Passed |
| Short outage and transient recovery, retry exhaustion and explicit recovery | Passed |
| Aggregate CDC and snapshot admission, concurrent pressure and cluster WAL monitoring | Passed |
| Target and credential isolation | Passed |
| Ordered and grouped concurrent-reader smokes | Passed |
| Reader cutover and rollback, local pooled session recycling | Passed |
| Remote journaled fresh install, logical restore, interrupted initial copy and uninstall | Passed |

Repository checks, Rust formatting, 87 Rust tests with two ignored, 40 Python
performance tests and 22 Python qualification tests passed.

## One-hour ordered reader gate

The historic workload uses 28,800 original commits at 8/s, 20-second native
maintenance, a five-second authenticated reader cadence, one CPU per service,
512 MiB for PostgreSQL, 2 GiB for pgduck, a 1536 MB engine query limit, zero
swap and a 90-second durable-feedback drain limit. The earlier failure on the
original packaged prerequisite remains part of the [qualification record](native-direct-default-53a21f7.md#ordered-one-hour-gate).

The installable projection runtime passed all 49 assertions.
Both mirrors matched the source exactly and the receipt, replay floor and
confirmed flush converged at 0/A2ECDAF8. The fixture verified safe feedback,
consistent readers, bounded retries and zero OOM kills. It removed its private
project after the run.

| Metric | Observed |
| --- | ---: |
| Original commits published exactly once | 28,800 |
| Durable-feedback drain (s) | 3.88 |
| Maximum observed backlog (commits) | 89 |
| Consistent reader statements | 713 |
| Unsafe feedback observations / frontier samples | 0 / 1,559 |
| Deadlock retries / maximum per publication | 44 / 1 |
| Native maintenance completions | 294 |
| Combined PostgreSQL and pgduck CPU (s) | 2,589.64 |
| Application latency p50 / p95 / p99 / max (ms) | 1.38 / 4.06 / 6.53 / 130.39 |

The earlier private projection run drained in 4.79 seconds. Each result is a
separate one-hour trial. The original v2 drain failure remains recorded.

## Pilot follow-up

Qualify the actual application pool's routing and session recycling through
cutover and rollback. The local rehearsal uses two fixture-owned PostgreSQL
sessions. The pilot uses bounded initial copy. Confirm the dataset fits the aggregate
bootstrap input limits of 100,000 rows and 64 MiB across the published tables.
The separately tested resumable-copy increment stages rows in a private heap.
Iceberg activation and the CDC handoff remain in development. [Resumable copy design](../design/native-resumable-copy.md)

## Repeat the local gate

Build the archive from the clean signed candidate and use the prerequisite
Dockerfile supplied by the archive. The local Compose health check requires
lake_replication at database startup, so layer the same archive onto the
prerequisite image using its installer. The native fixture validates the files
again after starting the containers. Export the image reference, the exact
Docker-reported image ID, the archive path and the two immutable storage image
references recorded in the evidence. Run from a checkout of 36a4e99 with its
pinned pg_lake submodule initialized and with exclusive benchmark host access.

~~~sh
export LAKE_MANAGED_NATIVE_ARCHIVE=/path/to/lake_replication-0.1.0-beta.5.tar.gz
export PUSH_PG_LAKE_IMAGE=lake-local-iceberg:pilot-fixture-36a4e99
export LAKE_PILOT_RUNTIME_IMAGE_ID=$(docker image inspect --format '{{.Id}}' "$PUSH_PG_LAKE_IMAGE")
python3 tests/local_iceberg/managed_reader_soak.py --strategy ordered --smoke --statement-snapshot
python3 tests/local_iceberg/managed_reader_soak.py --strategy ordered --statement-snapshot
~~~
