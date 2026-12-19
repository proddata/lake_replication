# Late-run direct publication catalog investigation

The existing 3 GiB no-reader control missed its 90-second drain deadline after
publishing 27,993 of 28,800 source transactions. The recorded engine container
memory limit had zero limit events. Its last ten-minute window averaged 7.07
published transactions per second against eight offered. Native vacuum median
elapsed time rose from 0.27 to 9.22 seconds for mirror A and from 2.42 to 7.93
seconds for mirror B from the first to last quarter of events on each table.
The 2 GiB no-reader control had similar vacuum growth and also missed its drain
deadline. Neither result provides a full-run CPU comparison or proof of an
isolated cause. [Investigation record](../roadmap/direct-write-path.md#efficient-investigation-of-late-run-slowdown)

## Prerequisites checked

The original 3 GiB result was unavailable in the current checkout and at the
historical local qualification location. The roadmap records its SHA-256 as
`5e9b3d4771719eaafbb6b32fb4e20ec4363b7d374bec5e47c67957b76247799b`.

The local-only corrected-reader archive was also absent. The compact evidence
preserves the default tag and exact historical native and storage image IDs.
Docker inspection of the three IDs returned `No such image`. The seven core
executable harness hashes in the current checkout all match the retained
corrected reader soak. [Compact reader evidence](../evidence/2026-11-22-wal-direct-selective-repeat.json)

A fresh runtime requires the pinned pg_lake source revision, the patched local
qualification runtime with repository extension SQL and workers, and the
successive prelock, selective-statistics and statement-snapshot child layers.
Validate the source guards at each layer. Build storage with the source-pinned
qualification storage recipe, preserving both source revisions and new IDs.
Any rebuilt control has its own provenance. Record Docker architecture and
capacity, prerequisite and image IDs, patch/source and library hashes, worker
build features and the resulting raw artifact digests. [Native child builds](../../experiments/wal_direct/read_snapshot/README.md) · [Storage recipe](../qualification/qualification-storage-fixtures.md)

## Discriminating measurement

1. Repeated catalog loading and decode are the first hypothesis. The earlier
   fixed-window profile without autovacuum measured catalog loading at 54.47%
   of publishing-backend CPU before compaction and 22.39% after. The sustained
   control shows aged file metadata and longer vacuum elapsed time. A material
   rise in catalog CPU and entries returned per published transaction would
   show that the loader output and its measured cost grow together.
2. Maintenance contention and waiting are also plausible. Compare native
   vacuum durations and sampled waits alongside throughput and backlog. If
   catalog CPU stays flat while waits increase, measure PostgreSQL and engine
   quota throttling and instrument the native wait around maintenance in a
   repeat before selecting an optimization.
3. The reported 3 GiB run weakens the hypothesis that engine cgroup memory
   limit events are required for the slowdown. Engine query execution,
   pressure below the ceiling and storage latency remain possible contributors.
   Backend timing and approximate sampled waits cannot isolate those costs.

A catalog load can yield multiple SPI rows for one file due to joins. The
existing native counter sums hash entries returned by each complete load,
including repeated loads of the same file. It omits rows the executor filtered,
heap/index tuples visited, and SPI rows collapsed into an existing hash entry.
If CPU rises without a similar increase in entries returned, collect bounded
executor plan/instrumentation samples of the same loader SPI query before
choosing a catalog change. Use the matching parameters, privileges, snapshot
and locking variant on the disposable mirror and collect scan/filter and buffer
statistics. Keep that probe separate from the timed benchmark. [Fixed-window CPU profile](wal-direct-native-stages.md) · [Native counter](../../experiments/wal_direct/stage_profile/patch.py)

## Available validation and remaining run

Offline regression checks exercised timestamped Compose events, minute-window
aggregation, recorded drain failure, duplicate publication rejection, missing
image preflight, the historical harness-hash gate and fresh-control option
validation. Those checks used synthetic samples. See the [run instructions](../../experiments/wal_direct/stage_profile/README.md#offered-load-profile) for smoke and full runs.

## Rebuilt smoke pair

Both 300-transaction runs with readers off, maintenance enabled and a 3 GiB engine cap passed all 26 checks each, including exact final rows. Peak queues were 48 transactions for the control and 53 with instrumentation. Neither had engine memory-limit events. The diagnostic windows covered 77 and 74 transactions. They validate collection only. Neither window included a completed vacuum. See the [local manifest](../evidence/2026-12-19-native-wave1.json) for the image and patch identities. The rebuilt pair uses pinned upstream storage images and a repaired worker. Compare only within the pair.

## Rebuilt one-hour control

The uninstrumented run at 8 source transactions/s with readers off and a 3 GiB engine cap passed 26 checks. Both tables matched exactly after 28,800 source transactions and 3.38 seconds of final drain. The queue peaked at 591 transactions and the p95 upper bound on publication latency was 69.74 seconds. Throughput fell to 7.34 transactions/s in minutes 10–20 and recovered to 8.05 in minutes 50–60. The historical drain failure did not recur in this run. The different runtime and a single repetition limit any causal interpretation.

The worker log includes one warm-up publication. Across all 931 publications, 786 flushed at the transaction limit, 144 on the interval and one on exit. The measured phase used 930 publications. The 32-transaction ceiling frequently bound even with a one-second window. The [asynchronous investigation](../roadmap/async-publication.md) should vary capacity separately from the interval. Check latency as well as throughput.

Local evidence under .qualification/lake-push-probe-20261219-100427-78310a74 uses harness 8b60b10e81910d90d4dc0583e313e69de33461ed. The results.json SHA-256 is 98d94bc75645090ec5fd82ad2ac8a656a91500628fd77370c390c62a2d073bb4. The run used the rebuilt smoke control images.

## Instrumented one-hour result and N2 decision

The paired diagnostic missed the unchanged 90-second deadline. The last sampled publication frontier was 28,711 of 28,800 (89 outstanding). Final equality was not verified. Cleanup succeeded. Both runs had readers off, maintenance enabled, a 3 GiB engine limit and zero engine memory-limit events. This pair does not isolate instrumentation overhead or establish sustainable capacity.

| Metric | Near minute 10 | Near minute 50 |
|---|---:|---:|
| Profiled transactions | 981 | 940 |
| Catalog CPU ms per transaction | 13.22 | 25.20 |
| Publishing backend CPU ms per transaction | 29.08 | 42.39 |
| Catalog entries returned per transaction | 842.64 | 1,365.43 |
| Median vacuum seconds A / B | 0.30 / 2.29 | 7.75 / 5.07 |
| Completed vacuums per table | 5 | 3 |
| Client extension / advisory lock wait observations | 12 / 0 | 18 / 4 |
| Instrumented transactions/s and peak queue | 8.14 / 61 | 7.92 / 66 |
| Matched control transactions/s and peak queue | 7.99 / 119 | 8.41 / 138 |

Repeated catalog work ranks first for explaining the increased backend CPU. Catalog CPU rose by about 12 ms of the 13.3 ms increase per transaction. Returned entries rose 62% and CPU per returned entry also rose. Separate load frequency, output per load and CPU per entry before changing the loader. Entries returned cannot measure filtered rows or scan work. Maintenance contention ranks second. The few completed vacuums and sampled waits warrant a targeted test but cannot establish blocking time. The final ten minutes averaged 7.20 transactions/s with peak backlog 519, outside most of the short profiling window. Neither window alone explains the timeout.

Local results.json under .qualification/lake-push-probe-20261219-110534-c53ec0ff has SHA-256 90728d6907a74c74f742eb643f1b8da172fb239b569bd0be79d69da4aff705dd. Harness e5bbadbca24abc5d3f31b17eec45df20418d5687 used the same images as the diagnostic smoke run. Reproduce using the full fresh control and profiled commands in the [stage profiler guide](../../experiments/wal_direct/stage_profile/README.md#offered-load-profile). Only the diagnosis is complete.

## N6 controlled file-count experiment

The [catalog cost breakdown](../../experiments/wal_direct/stage_profile/catalog_cost.md) found four loads per source transaction plus two per publication in all 68 sampled mixed batches. Load frequency barely moved. Output increased from 207 to 336 entries per load and CPU per returned entry increased from 15.69 to 18.45 microseconds. A 128-transaction limit can reduce publications while leaving most per-transaction catalog work intact. Native lock self time also rose from 0.33 to 9.17 ms per transaction.

The [replay procedure](../../experiments/wal_direct/stage_profile/catalog_cost.md#run-the-fixed-compaction-comparison) tests file count on fresh mirrors with identical growth and two batches of 32 transactions after the intervention. It uses a 2 GiB engine cap with no readers and no automatic table maintenance. Compare only within these four arms. Each started replay preparation at 510 files. Explicit VACUUM on both tables reduced this to two files. See the [local evidence](../evidence/2026-12-19-native-wave2.json) for identities and hashes.

| Run order | Catalog CPU ms/tx | Replay CPU s (PG + engine) | Worker s | Vacuum s | Worker + vacuum s | Replay / whole-fixture requests |
|---|---:|---:|---:|---:|---:|---:|
| Control 1 | 7.38 | 5.18 | 6.129 | 0 | 6.129 | 1,046 / 3,132 |
| Compact 1 | 2.07 | 4.71 | 5.626 | 0.580 | 6.206 | 1,044 / 3,162 |
| Compact 2 | 2.04 | 4.75 | 5.650 | 0.739 | 6.389 | 1,044 / 3,162 |
| Control 2 | 7.68 | 5.08 | 6.038 | 0 | 6.038 | 1,046 / 3,132 |

All four arms passed source and mirror comparisons, checkpoint and feedback checks. Compaction lowered the average catalog CPU per transaction by about 73% and reduced entries per load from 320 to 66. Replay alone finished sooner in both pairs. Adding the vacuum time made the compacted cases 0.08 and 0.35 seconds slower than their controls. These sums exclude setup, source queueing and verification. CPU excludes the vacuum interval. Each replay created a net 256 files across the mirrors. Native lock self time stayed near 0.005 ms per transaction in all arms. This test did not reproduce the lock costs of concurrent maintenance.

**Decision.** Keep automatic maintenance settings unchanged. A vacuum before every such replay failed to pay for itself over 64 transactions. File growth is a measurable contributor. Next test the break-even interval with a longer replay and a fixed maintenance budget. Keep the mixed changes ordered and measure application p99, publication lag, WAL and maintenance overlap under offered load before recommending a policy. Two short repetitions cannot qualify capacity or attribute the full-run timeout.

## Extending the compaction comparison to 192 transactions

Four new [six-batch replays](../../experiments/wal_direct/stage_profile/catalog_cost.md#longer-replay) used the same 510-file starting point and reversed order. All passed the exact mirror, checkpoint and feedback checks. The [follow-up manifest](../evidence/2026-12-19-native-followup.json) includes input and result hashes and cumulative timings. File counts cover both tables.

| Arm | Final files | Entries/load | Catalog CPU ms/tx | Worker s | Vacuum s | Combined s |
|---|---:|---:|---:|---:|---:|---:|
| Control 1 | 1,278 | 448 | 7.58 | 18.194 | 0 | 18.194 |
| Compact 1 | 774 | 194 | 11.87 | 19.450 | 0.647 | 20.097 |
| Compact 2 | 774 | 194 | 11.96 | 19.078 | 0.709 | 19.787 |
| Control 2 | 1,278 | 448 | 7.93 | 18.399 | 0 | 18.399 |

The compacted arms never broke even at any measured 32-transaction boundary. In both, catalog CPU rose from about 42 ms in the first replay batch to over 900 ms in the sixth. The short replay's initial advantage reversed. A trigger based only on file count would miss this behavior. Keep current maintenance defaults. These are prequeued batches with target autovacuum disabled. Neither the time sums nor the catalog counters establish an application latency guarantee.

### Locked metadata query

Three native auto_explain attempts produced no matching nested plan. The [fallback probe](../../experiments/wal_direct/loader_probe/README.md) used a reconstructed parameterized loader query under FOR UPDATE and rolled it back. The four-batch and both ten-batch checks passed. At ten batches the statistics index scan for mirror A produced the following observations. The data-only predicate excludes delete files.

| Fixture | Data files | Full / selective result rows | Statistics rows filtered in selective scan | Full / selective root buffer hits |
|---|---:|---:|---:|---:|
| No vacuum | 639 | 1,278 / 639 | 639 | 12,262 / 7,789 |
| Vacuum after batch four | 385 | 770 / 385 | 385 | 7,426 / 4,731 |

Selective projection halved output and reduced buffer hits. The scan still filtered one statistics row per returned row on this two-column fixture. These standalone plans do not explain why the actual publishing backend used more CPU after vacuum. A fresh prepared statement can have a different plan from a reused SPI statement. Capture the plan inside the publisher, including parameter choices, row estimates and plan reuse, before changing native locking or indexing. The [independent-key grouping experiment](../qualification/native-direct-followup.md#consolidating-one-32-transaction-batch) is a separate way to address file growth at write time.
