# Managed ordered and grouped publication on e265957

On 19 December 2026 both strategies published 7,200 of 7,200 mixed transactions in one 15-minute pair. Grouped publication used 71.6% less combined PostgreSQL and pgduck CPU and served 81.8% fewer observed mirror object requests. Application p99 increased by 0.93 ms and median latency nearly doubled. The reverse pair reproduced the direction of the latency difference. Both pairs leave the [one-hour concurrent-reader gate](../roadmap/native-direct.md#wave-3--qualify-the-integrated-candidate) open.

| Metric | Ordered first | Grouped second |
| --- | ---: | ---: |
| Application round trip, median / p95 / p99 (ms) | 1.28 / 3.91 / 5.44 | 2.40 / 4.57 / 6.36 |
| PostgreSQL / pgduck CPU (s) | 500.16 / 200.98 | 122.71 / 76.56 |
| Combined CPU (s) | 701.14 | 199.28 |
| Drain through confirmed WAL feedback (s) | 13.21 | 1.08 |
| Sampled publication delay upper bound, p95 (s) | 22.42 | 3.25 |
| Maximum observed backlog (commits) | 257 | 12 |
| Publications / average commits per publication | 261 / 27.59 | 753 / 9.56 |
| Observed mirror object requests | 119,136 | 21,628 |
| Generated WAL / peak observed retained WAL (MiB) | 616.48 / 57.62 | 115.98 / 9.15 |
| PostgreSQL / pgduck cgroup lifetime peak (MiB, rounded) | 512 / 920 | 252 / 973 |
| Peak / last sampled files across both tables | 1,284 / 1,219 | 146 / 34 |
| Logged vacuum events / deadlock retries | 72 / 33 | 86 / 0 |

Each arm passed 27 checks. Both tables had 21,602 rows each. Sorted mirror rows matched their source exactly and final hashes agreed across arms. At the end, confirmed flush, replay floor and publication LSN agreed within each arm. All sampled feedback positions stayed within the durable boundary. Neither arm recorded an OOM kill or bulk journal staging.

The controller selected the strategy. PostgreSQL recorded zero grouped planner calls for ordered and 754 for grouped including warmup. Ordered hit its 32-commit cap 131 times. Every grouped batch flushed on the interval. The comparison measures the whole managed path with the same limits and different realized batches. File counts depend on when maintenance runs.

## Grouped first

| Metric | Grouped first | Ordered second |
| --- | ---: | ---: |
| Client median / p95 / p99 (ms) | 2.36 / 4.46 / 6.46 | 1.28 / 3.82 / 6.16 |
| Combined CPU (s) | 199.94 | 726.26 |
| Drain through feedback (s) | 0.46 | 37.24 |
| Sampled publication delay upper bound, p95 (s) | 3.26 | 31.55 |
| Maximum observed backlog (commits) | 14 | 289 |
| Publications / grouped planning calls including warmup | 751 / 752 | 267 / 0 |
| Observed mirror object requests | 21,574 | 119,242 |
| Generated WAL / peak observed retained WAL (MiB) | 115.09 / 8.73 | 618.90 / 51.53 |
| Peak / last sampled files | 144 / 18 | 1,366 / 753 |
| Logged vacuum events / deadlock retries | 86 / 0 | 72 / 35 |

Both arms passed 27 checks each, with identical final row hashes across all four runs and matching feedback, replay and publication positions within each run. Grouped saved 72.5% combined CPU but added 1.08 ms to median client latency and 0.30 ms to p99. Two pairs cannot establish the cause. All grouped batches flushed on the interval. Ordered hit the transaction cap 122 times.

At 22:12:29.682 UTC the ordered publisher (PID 298) deadlocked with PID 40, which logged compaction of 745 files into one on iceberg_mirror.a 109 ms later. The worker logged SQLSTATE 40P01, retained safe feedback at 0/1B772140 and retried after a 100 ms backoff. The next publication completed that same 32-transaction batch at 0/1B8D6B40. [Bounded retries](../qualification/wal-direct-deadlock-recovery.md) recovered this batch. Maintenance contention remains a performance risk. The host also read a short slice of container logs during the last minute of ordered writes to identify the blocking process.

### Why the publisher waited

In pg_lake 8180647d, pg_lake_table/src/fdw/writable_table.c defines class 101 as the transaction-scoped update lock and takes it before compaction. The scan in pg_lake_table/src/fdw/pg_lake_table.c requests it for UPDATE and DELETE. Inserts can proceed without that lock. The publisher waited for class 101 on relation 19330 while compaction waited for transaction 54635. Earlier inserts changing file metadata could explain the reverse dependency. The server trace does not identify the exact metadata object.

Keep bounded retries. The [earlier prelock experiment](wal-direct-prelock.md) saw no deadlocks but failed the sustained 8/s drain. A managed trial should validate generation and target ownership, acquire native update locks in sorted OID order before any writes, and compare wait time, backlog, drain and retry counts under identical maintenance. Verify abort releases locks without advancing feedback. Do not grant the experimental superuser bridge to workers.

## Method and reproduction

The [fixture](../../tests/local_iceberg/managed_grouped_benchmark.py) installs the opt-in package from signed merge e265957bdff20283066d27dee4e6a618ec9fb688 on fresh volumes per arm. One source transaction warms both tables before measurement. A persistent psql client offers eight transactions per second with catch-up. Each inserts four rows of 256-byte text per table and, after the first transaction, updates one prior key and deletes another per table. Native autovacuum uses a 20-second interval. Identical test wrappers configure one-second coalescing and a 32-commit cap for the installed worker. These settings are specific to the benchmark.

The PostgreSQL 18.6 ARM64 container has one CPU and 512 MiB. pgduck has one CPU, 2 GiB and a 1536 MB query limit. Swap is disabled. CPU includes in-container observers during writes and drain and excludes MinIO and host work. Memory peaks include startup and file cache. Client timings include Docker transport. The observer sleeps two seconds between samples, so short peaks may be missed. Verification follows measurement. The drain deadline is 90 seconds. This workload has no concurrent mirror reader or application-only control.

Use the [recorded archive, library hashes, image references and run digests](../evidence/2026-12-19-managed-grouped-baseline.json). With the fixture present on the candidate checkout, export the three PUSH image variables from the manifest and set LAKE_MANAGED_NATIVE_ARCHIVE to the verified candidate tarball. The cached base image label refers to M1. The installer replaced its extension and workers before each run. Both installed direct executable hashes matched the candidate archive.

~~~sh
python3 tests/local_iceberg/managed_grouped_benchmark.py --transactions 48 --naptime 5
python3 tests/local_iceberg/managed_grouped_benchmark.py --transactions 7200 --interval 0.125 --naptime 20 --order ordered-first
python3 tests/local_iceberg/managed_grouped_benchmark.py --transactions 7200 --interval 0.125 --naptime 20 --order grouped-first
~~~

The first smoke pair stopped because the earlier runtime image was unavailable. The second stopped because the cached image lacked a patchset marker. The fixture recorded actual shared-library hashes instead. Both 48-transaction smoke arms then passed. The sustained fixture counts grouped planning calls including retries, so it allows more calls than successful publications. Raw evidence is local only. No production capacity claim follows from these pairs.

## Four-mode timing smoke tests on b5da589

The [diagnostic fixture](../../tests/local_iceberg/managed_latency.py) ran twice against the signed b5da589 archive with the fixture added to its checkout. Each mode used fresh volumes, the same mixed transactions, a warm connection and no concurrent polling during writes. All eight arms passed with matching final source hashes, exact mirrors where enabled and successful cleanup. The [local evidence summary](../evidence/2026-12-19-managed-diagnostics.json) records the runtime and raw result digests.

| Mode | Ordinary client / backend median (ms) | Single request client / backend median (ms) |
| --- | ---: | ---: |
| Application only | 3.82 / 2.33 | 3.46 / 1.70 |
| Journaled | 1.68 / 0.95 | 1.57 / 0.72 |
| Ordered | 2.29 / 1.37 | 1.54 / 0.72 |
| Grouped | 2.84 / 1.71 | 2.16 / 0.97 |

The backend window spans BEGIN through the first statement after COMMIT. Ordinary mode includes local psql exchanges. The single request removes those exchanges. The client also measures transport and scheduling. These six-second samples changed both order and protocol. Even the application-only control had higher median latency than the replication arms. Use these results to verify instrumentation only. Repeat both orders within each protocol at sustained load before attributing differences to replication.

~~~sh
python3 tests/local_iceberg/managed_latency.py --transactions 48 --naptime 5
python3 tests/local_iceberg/managed_latency.py --transactions 48 --naptime 5 --single-request --order grouped ordered journaled application
~~~
