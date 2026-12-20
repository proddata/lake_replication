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

## Range validation on million-row mirrors

The [next experiments](../../experiments/wal_direct/consolidation/README.md#validation-range-ordered-fallback-and-sustained-load) retain the original left join and exact multiplicity requirement. The candidate restricts each mirror scan to the minimum and maximum required key for that table. This includes canceled operations. A table with no required keys needs no scan. The [manifest](../evidence/2026-12-19-native-range.json) identifies the inputs and private runtimes.

Each mirror held 1,000,004 rows across 101 files. Both layouts used the same extra keys, half below and half above the mutation range. In the disjoint layout each extra file sat entirely outside the range. In the overlapping layout every extra file spanned the range. All measured folds processed the same 384 mutations and produced 198 effects. In each fixture the control, candidate, candidate and control each ran four calls per transaction. The medians below exclude each transaction's first call, leaving six measurements per variant. Separate runs repeated the dynamic guard queries under EXPLAIN ANALYZE with the original arguments.

| Layout | Original fold ms | Filtered fold ms | Files scanned per mirror, original → filtered | Scan rows per mirror, original → filtered |
|---|---:|---:|---:|---:|
| Disjoint | 273.38 | 7.92 | 101 → 1 | 1,000,004 → 4 |
| Overlapping | 280.86 | 21.30 | 101 → 101 | 1,000,004 → 4 |

The second layout still reads every file. Filtering reduces rows returned to the join even when file pruning cannot help. These are planner-reported file counts and actual scan output rows, independent of object caching. Scattered updates with very distant keys can leave nearly the entire mirror inside the range. No uniform cost bound follows from these results.

Both layouts rejected a duplicate, a missing key and a collision on a canceled key. Real WAL publication, retry assertions, the injected worker exit before feedback and restart preserved exact rows.

## Automatic ordered fallback

The separate wave2-guard fixture passed 33 checks. A key move with a valid update on the other mirror committed before a simulated exit. Restart skipped that durable window and published a TRUNCATE followed by one insert. Repaired target eligibility allowed replay and a subsequent ordinary group succeeded. Malformed requests, missing or duplicate old identities, a destination collision, multiple special operations, target drift and incompatible source descriptors failed closed. The fallback classifies the original window before DML and retains its original receipt. It assumes an exclusive trusted writer. Only the [documented shapes](../../experiments/wal_direct/consolidation/README.md#validation-range-ordered-fallback-and-sustained-load) are eligible.

## Sustained paired trial

The [load fixture](../../experiments/wal_direct/consolidation/sustained.py) uses the coordinated reader image and the same 258-file starting population as the aged comparison. At eight mixed commits per second each 15-minute arm targets 7,200 transactions in 225 publications. The grouped arm includes range validation. The comparison measures their combined effect. It cannot separate grouping from range filtering. Both use a 60-second flush interval, a 32-commit limit and a 90-second drain deadline. Native VACUUM starts at five seconds and repeats every 20 seconds. The reader checks the three cross-table aggregates during publication, followed by full multiset equality at the end.

Both 24-second smoke tests passed. The ordered arm drained slowly enough to cross the next scheduled vacuum and ended with just two files despite a sampled peak of 518. End counts alone can conceal intervening work.

The first grouped 15-minute attempt **failed**. The client recorded 6,778 completed transactions. The last sample showed 6,752 published and equal feedback and publication positions. The worker reported an incomplete PostgreSQL message. PostgreSQL logged a replication timeout after a 223-second gap in its logs. The host power log recorded a 225-second sleep ending at 14:24:47 UTC. The fixture stopped without restart or final equality verification. The five checks before the failure only cover setup. Preserve this gap in recovery coverage. The subsequent trials used temporary host idle-sleep prevention and unchanged PostgreSQL timeouts.

The [lag calculation](../../experiments/wal_direct/consolidation/lag.py) uses client response time and the first progress observation covering the commit, including the final observation after worker shutdown. It includes polling delay. Queue, slot retention and file counts are sampled about once per second and can miss peaks. WAL generated includes all activity on the instance. Retained WAL is the distance from the current insert position to the slot restart position. It does not represent physical disk usage.

| Completed 15-minute runs | Ordered | Grouped with range filter |
|---|---:|---:|
| Committed / offered | 7,200 / 7,200 | 7,200 / 7,200 |
| Client p99 ms | 9.76 | 6.95 |
| Observed publication p95 s | 7.40 | 4.43 |
| Observed publication p99 s | 8.05 | 4.80 |
| Drain s | 3.329 | 0.184 |
| Peak sampled queue, commits | 74 | 34 |
| Generated WAL MiB | 599.2 | 56.0 |
| Peak sampled retained WAL MiB | 26.0 | 2.56 |
| Peak sampled files / final files | 646 / 518 | 262 / 34 |
| Consistent reader samples | 4,815 / 4,815 | 5,285 / 5,285 |

Both completed arms matched exact final rows, caught up on feedback and ran 90 individual table vacuums. No sample showed feedback ahead of publication. The managed journal regression also passed. The grouped candidate generated about 91% less WAL in this one completed pair. Keep it experimental pending repeated runs, a broader distribution of keys, automatic maintenance, CPU, memory and request measurements, and recovery after a real disconnect. No one-hour or five-minute batching qualification follows from these results.

The load tests used the original Compose settings. The optional object-store exporter logged 925 missing-prefix warnings during the successful grouped run. After disabling that exporter in Docker, a new local journal lifecycle run verified the PostgreSQL catalog, replication and restart with zero such warnings across 23 checks. The manifest distinguishes the two Compose inputs. The performance comparison predates this configuration change.
