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
