# Grouped WAL publication on seeded mirrors

19 December 2026. This [private experiment](../../experiments/wal_direct/consolidation/README.md#aged-mirrors-rejected-windows-and-larger-groups) follows the [fresh mirror comparison](../qualification/native-direct-followup.md#ordinary-wal-comparison). The [manifest](../evidence/2026-12-19-native-aged.json) records local results hashes, checkout and SQL inputs, binaries and images. The coordinated reader image includes experimental lock ordering, selective statistics and statement snapshots. All arms use the same native runtime for the aged comparison.

## Aged comparison

Each arm starts with a new stack and an identical file population. The two mirrors each contain four original rows and 128,000 additional negative keys in 128 files, for 258 files total. The extra keys do not overlap the mutations. This approximates catalog growth with clean, disjoint files. It omits a long history of delete files, schema changes and object churn.

A persistent source client targets eight mixed commits per second on a fixed schedule with catch-up. Each commit inserts four rows, updates one and deletes one per table. After 128 commits the worker exits. The client measures transaction round trips through psql including Docker transport. The p99 is the second slowest observation per arm. Final drain starts after the last client response and ends when the worker exits. It does not measure individual row visibility.

One concurrent reader compares counts, ID sums and updated counts across both mirrors in a single statement with a 150 ms pause after each response. Read counts depend on query latency and drain duration. Each fixture disables automatic target vacuum and schedules one sequential VACUUM of A and B at five seconds. Actual overlap depends on publication speed. A faster arm can have a different number of published windows when maintenance acquires locks.

| Run order | Client p99 ms | Final drain s | VACUUM wall s, A+B | Final files | Reader samples |
|---|---:|---:|---:|---:|---:|
| Grouped 1 | 19.21 | 0.235 | 0.76 | 26 | 92 |
| Ordered 1 | 4.28 | 2.889 | 2.52 | 390 | 106 |
| Ordered 2 | 6.15 | 2.883 | 2.45 | 390 | 105 |
| Grouped 2 | 5.05 | 0.293 | 0.73 | 26 | 93 |

All four arms committed four publications, caught up on feedback and matched the full source multisets. No aggregate mismatches occurred in 396 reads. This reader can miss differences that preserve the three aggregates. VACUUM wall time includes any waits for the publisher. The lower file count and shorter final drain repeated. The first grouped run had the highest client p99. The second pair reversed the latency ordering. These small samples leave application impact unresolved.

## Initial-state validation

Before slot creation, each arm ran the same synthetic 384-change fold four times on fresh targets and four more after seeding. This timed the complete folding function including both initial-count joins with the native target locks already held. No result was applied. The ordered arm used this function for the diagnostic only. Each call returned 198 surviving changes. Excluding the first call in each transaction, the median of 12 samples per condition rose from **5.69 ms to 59.18 ms**. Both row count and file count changed together. The measurement cannot isolate either variable or attribute all of the increase to the joins.

Keep the initial-count checks, including canceled keys. Before extending the run, measure a bounded key filter on the mirror side of the joins and check actual scan work with overlapping and disjoint keys. Verify duplicate detection and absent-key rejection on the same inputs. Compare against unchanged SQL before adoption.

## Rejected WAL windows

On the separate wave2-guard image each test buffered a valid update followed by an incompatible transaction. Two attempts each rejected a key change, TRUNCATE, a target with a new default and a changed source descriptor. The complete stream row, feedback and both mirrors remained unchanged. A manual fixture-only switch to ordered publication replayed the key change and TRUNCATE. Removing the default allowed grouped replay. Each recovered pair advanced by two commits in one publication. The source descriptor change ended the test with retained work. No automatic fallback, managed rebuild or ownership fence was exercised.

## Grouped capacity

On the private wave2-batch image, both arms started with the same 128 prequeued transactions and 1,536 changes, two files, a 60-second interval and the same grouped SQL ceiling. The default worker cap of 32 produced four publications, 30 final files and 0.620 seconds of worker wall time. A cap of 128 produced one publication, six files and 0.299 seconds. Both matched all 388 rows per table and caught up on feedback. SQL rejected 129. A second 128-commit batch in the larger arm committed before an injected exit. Feedback stayed behind and restart skipped the durable batch and published one new commit.

These are single observations on fresh mirrors including process startup and exit. At eight commits per second, 128 transactions fill in about 16 seconds. The row and byte bounds can force earlier publication. A five-minute window remains untested. Keep the default ceiling unchanged.

Across eight disposable runs, 145 checks passed including 21 managed journal lifecycle checks on the coordinated reader runtime. The private SQL assumes one trusted writer and independent keys. This evidence leaves sustained throughput, WAL retention, CPU, memory, request volume and managed failover open.
