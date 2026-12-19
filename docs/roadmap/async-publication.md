# Investigate asynchronous Iceberg publication

**Proposal for [N6 and N11](native-direct.md).** Can continuous PostgreSQL change capture keep Iceberg mirrors within five minutes of the source at a lower cost to the application? Prioritize the native direct worker and compare it with the journaled path. Keep live publication available and the packaged default unchanged.

## Why test a longer window?

Larger batches may amortize catalog loading and metadata commits, produce fewer small files and reduce compaction work. They can also concentrate CPU, memory and lock contention into bursts. Journal staging still costs resources even when Iceberg commits become infrequent.

At eight source commits per second, idealized full windows yield the following counts. These assume sufficient capacity, no early flushes and negligible apply time. One publication may affect several table snapshots.

| Window | Source transactions per batch | Publications per hour |
|---|---:|---:|
| Per commit | 1 | 28,800 |
| 1 second | 8 | 3,600 |
| 10 seconds | 80 | 360 |
| 60 seconds | 480 | 60 |
| 5 minutes | 2,400 | 12 |

**Five minutes is currently unsupported.** Both paths allow 0–60,000 ms. The [ordinary direct worker](../performance/wal-direct-coalescing.md) and [native SQL](../../experiments/wal_direct/install.sql) cap batches at 32 transactions. Ordinary direct also limits input to 4,096 rows and 8 MiB. At eight commits per second, count pressure alone forces publication in about four seconds. Test streamed transactions separately. The [journal supervisor](../performance/local-coalescing-windows.md) flushes early at the journal transaction limit or 75% of its payload budget. Check publisher limits separately from journal capacity.

## Architectures to compare

| Path | Pending changes | Recovery and cost |
|---|---|---|
| Native direct, first experiment | Bounded memory and disposable spill with WAL retained for replay | Acknowledge only through durable safe progress. Budget retained WAL, spill and restart time. |
| Journaled, comparison | Durable PostgreSQL staging | Acknowledge after durable admission. Measure staging WAL, storage and cleanup separately. |
| External staging, deferred | Durable change files with a recoverable manifest and checkpoint | Requires independent durability, fencing and replay evidence before acknowledgement. |

Keep scheduling independent of the writer. Preserve [publication contracts](../design/direct-publication.md), including one writer per target, source commit order and atomic visibility across affected tables. An earlier open streamed transaction can hold back the safe replay position. A timer or spill file never authorizes WAL feedback.

## Freshness policy to test

Measure from source commit to first visibility in a fresh reader snapshot. Start the deadline at the oldest unpublished commit and reserve time for apply. A 30-second apply budget leaves at most 270 seconds to wait, less any capture lag. New arrivals must not reset the clock. Flush early on count, byte, spill or WAL pressure. Drain overdue work immediately after restart. Report missed targets during overload and outages separately.

## Assignable investigation

Run `python3 tools/plan_async_publication.py` to print the [offline matrix](../../tools/plan_async_publication.py) for A1 and A2. This starts no services. The default mixed workload changes 12 rows per transaction across two tables. At eight commits/s, 60 seconds produces 5,760 changes, above the 4,096-row bound even if the transaction cap increases. With 30 seconds reserved for apply, 270 seconds produces 25,920 changes. Measure payload bytes separately. Cases marked unsupported require changes to the fixture or runtime before testing.

The [128-transaction experiment](../../experiments/wal_direct/batch_capacity/README.md) passed [bounded recovery and batching checks](../qualification/native-direct-wave2.md#higher-transaction-cap) with a preloaded insert workload. Run A1 and the A2 sweep before adopting a cap. The [mixed-workload profile](../../experiments/wal_direct/stage_profile/catalog_cost.md) showed four catalog loads per source transaction plus two per publication across the measured windows.

- [ ] **A1 · Performance agent.** After the [sustained control](../performance/wal-direct-late-catalog.md), run an application-only baseline and both paths at 1, 10 and 60 seconds with current bounds. Record actual batch sizes, flush reasons and time spent staging, waiting and applying. Keep existing benchmark inputs frozen.
- [ ] **A2 · Publication agent.** Use A1 to identify binding limits. Prototype bounded grouping of complete transactions in an isolated fixture. Vary capacity at fixed interval, then interval at fixed capacity. Review Rust and SQL guards together. Flush earlier or use the supported large-transaction path when work cannot fit.
- [ ] **A3 · Recovery agent.** Prepare cases alongside A2, then run on both candidates. Exercise a lone final commit, stop and restart mid-window, crash before commit, lost reply, storage outage, overlapping streams and oversized transactions. Include repeated updates, key changes, deletes and TRUNCATE. Verify exact rows, cross-table consistency, checkpoints, slot feedback and catch-up without duplicate effects.
- [ ] **A4 · Performance agent.** After A2 and A3, compare both paths with a 300-second freshness target. Repeat in reversed order on matched aged mirrors for several hours. Hold source trace, hardware limits, maintenance, readers and drain deadline fixed. Test steady, bursty and sparse traffic with insert-heavy and update-heavy workloads.
- [ ] **A5 · Integrator.** Publish a [performance report](../performance/README.md) with pinned inputs, limits, failures and a recommendation for each workload. Feed results into N11 before deciding whether to offer an opt-in profile.

## Decision criteria

Compare application p99 latency during flushes and overall, CPU, peak memory and spill, WAL generated and retained, throughput, recovery time, publication count, snapshots per table, file sizes, object requests and maintenance time. Report visibility p50/p95/p99, maximum age and count over 300 seconds. Track queue growth across windows.

Advance a candidate only if correctness passes, healthy runs meet the target without growing backlog, and measured savings justify the application impact against shorter windows. Prefer the shortest window that delivers comparable savings. Preserve failed runs, including early flushes that prevent meaningful batching.

## Separate follow-up for current-state mirrors

Once ordered batching is qualified, test consolidating repeated changes to a key. An insert followed by several updates may need only the final row. An insert and delete of a previously absent key may cancel. Compare against ordered replay with unchanged TOAST values, key reuse, delete and reinsert, schema changes and TRUNCATE boundaries. Exclude history consumers and preserve checkpoint and transaction guarantees. Keep consolidation disabled during A1–A4 to measure its effect independently.

The [private planner and native comparison](../../experiments/wal_direct/consolidation/README.md) now cover a two-table subset. Folding alone did not reduce the final file count. Grouping the remaining independent operations reduced it from 130 to 6 on this synthetic input. The [ordinary WAL overlay](../qualification/native-direct-followup.md#ordinary-wal-comparison) now exercises original-request receipts, atomic initial counts and recovery before feedback. The [seeded mirror comparison and WAL rejection tests](../performance/wal-direct-grouped.md) cover scheduled maintenance, a reader, rejected windows and fixture-only replay. The [range filter](../performance/wal-direct-grouped.md#range-validation-on-million-row-mirrors) reduced validation time on two layouts. Widely scattered mutations, verified ownership and five-minute freshness remain open.
