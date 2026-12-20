# Potential improvements to the direct Iceberg write path

Status: experiment plan, updated 22 November 2026. The existing-path metadata experiment below has an opt-in prototype and bounded measurements. Typed/columnar interfaces remain proposals. This follows the bounded native lock-order experiment and its diagnostic profiling; it does not select a new write interface.

## Goal and current flow

Reduce conversion, statement-execution and temporary-file work between logical decoding and final Iceberg publication. Preserve native Iceberg semantics, exact replay and the existing acknowledgement boundary.

The two current replication designs differ before final-table application:

```text
Direct:
Application heap → WAL → direct worker → SQL against final Iceberg tables
    → pg_lake native write machinery → final Parquet files + Iceberg metadata

Journaled:
Application heap → WAL → receiver → durable PostgreSQL change journal
    → publisher → SQL against final Iceberg tables
    → pg_lake native write machinery → final Parquet files + Iceberg metadata
```

The application heap is the source table. Neither flow requires another application-data heap as part of pg_lake's final writer. The journaled design deliberately adds durable change storage; its source acknowledgement follows durable staging. Direct publication acknowledges source WAL after final publication and the replication checkpoint commit.

The direct worker currently constructs JSON change envelopes and SQL calls. The apply functions reconstruct PostgreSQL values and execute INSERT/UPDATE/DELETE against the final Iceberg-backed foreign tables. For PostgreSQL-executed row writes, the pinned pg_lake implementation can then take this path:

```text
Decoded changes → JSON/SQL → PostgreSQL executor tuples
    → temporary CSV → pgduck conversion → final Parquet
    → native Iceberg metadata publication + replication checkpoint
```

This is a conceptual flow: mutation algorithms and query pushdown can take different branches. CSV is a native intermediate format, not the final Iceberg data format or our durable replication journal.

Source anchors in the pinned checkout:

- [The data-file receiver](../../vendor/pg_lake/pg_lake_table/src/fdw/multi_data_file_dest.c) creates a temporary CSV receiver, then calls `PrepareCSVInsertion` when it flushes.
- [The native writer](../../vendor/pg_lake/pg_lake_table/src/fdw/writable_table.c) converts that CSV into the table format through `ConvertCSVFileTo`. It also has `AddQueryResultToTable` / `PrepareToAddQueryResultToTable` paths for writing engine query results.
- [The position-delete receiver](../../vendor/pg_lake/pg_lake_table/src/fdw/position_delete_dest.c) also uses intermediate CSV. Its existence does not mean every DELETE in our workload uses that branch; the previous [publication profile](../performance/wal-direct-publication-profile.md) found a candidate in that path had no useful gain for the tested workload.

“Direct” therefore describes removal of durable bulk change journaling. It does not imply a single conversion, zero-copy transport, or the absence of temporary files.

## Options

| Option | Proposed change | Potential benefit | Main work and risk |
| --- | --- | --- | --- |
| A. Improve the existing SQL/native path | Reduce repeated metadata reads, coordinate maintenance, and combine operations only where dependencies permit | Lower cost while retaining the current apply and commit mechanisms | Unsafe regrouping can change mutation order or affected-row checks; native caches must see transaction-local changes |
| B. Replace the native CSV handoff | Feed PostgreSQL executor tuples into a bounded typed batch or binary/columnar handoff consumed by the engine | Avoid CSV formatting, escaping, reparsing and some temporary-file I/O; may benefit journaled publication too | Define an actual supported producer/consumer API, type conversions, backpressure and resource ownership; such an interface is not established by this proposal |
| C. Add a native change-batch API | Let the direct worker submit bounded typed INSERT/UPDATE/DELETE batches to a PostgreSQL/native entry point | Potentially avoid JSON reconstruction and many per-operation SQL calls as well as CSV | Requires relation/type validation, mutation semantics, dependency handling and integration with transaction-scoped native publication |
| D. Write Parquet in the worker and register files natively | Worker generates candidate files; a native transaction validates and publishes them with the checkpoint | Could remove most PostgreSQL row-by-row write conversion for INSERT-only ingestion | File schema/field IDs, partitioning, statistics, credentials, orphan cleanup and native registration compatibility become substantial responsibilities; general UPDATE/DELETE remains harder |

These options can be combined, but should be evaluated independently first. A typed handoff could use a binary row protocol, a columnar batch, or an Arrow-compatible representation if the chosen integration supports it. That is a design choice to prototype, not a claim that pg_lake currently exposes such an API. Logical decoding and PostgreSQL types may still require parsing/conversion even after CSV is removed.

Option B has a broader scope than direct replication: both replication designs use native final-table writing. Savings in that common path must not be presented as savings attributable solely to journal removal. Option C could also expose a shared entry point for the journal publisher later.

## INSERTs versus mutations

INSERT-only batches are the best first experiment. Once values are correctly typed, they can become new Parquet files with the required Iceberg field IDs, partition values and statistics.

UPDATE and DELETE require identifying existing rows and choosing the native rewrite/delete strategy. Removing CSV alone does not remove file discovery, metadata scans, row matching, copy-on-write, deletion tracking or compaction. A typed change API should initially reuse these native mechanisms.

Do not sort all changes by operation or key merely to obtain larger batches. Repeated changes to a key, key-changing updates, delete/reinsert, TRUNCATE, cross-table ordering and transaction dependencies need explicit treatment. Any restricted grouping policy should have a documented eligibility check and a fallback to ordered application.

## Correctness requirements

Every candidate must preserve these properties:

- Final data, native catalog changes and the replication checkpoint retain the current same-instance transaction/recovery contract. A raw object upload does not authorize advancing the checkpoint or acknowledging WAL. Do not assume an arbitrary external catalog offers the same atomicity.
- Retried publications do not duplicate changes. Confirmed transaction aborts and unknown COMMIT outcomes remain distinct; a lost response requires durable-state reconciliation.
- Large streamed transactions remain atomic. Bounded batches/chunks and disposable spill do not become independent acknowledgement points. Replay rewinds completely, and safe feedback still protects other unfinished source transactions.
- Type fidelity remains exact: SQL NULL versus JSON null, large numeric and JSONB values, bytea, text escaping, Unicode, timestamp/date behavior, supported ranges and schema/field mapping all need validation. Preserve the qualified type subset until broader coverage passes.
- Missing/duplicate mutation matches, unsupported schemas, type failures, cancellation, storage errors and quota exhaustion fail without committing a partial mirror or advancing its receipt.
- Temporary buffers/files and uploaded-but-uncommitted objects have bounded resource use and a cleanup/recovery story. Process memory, temporary disk, object storage, retained WAL and backlog must all be accounted for.

## Test plan

### 1. Measure where conversion time goes

Initial measurements on the coordinated runtime are now available in the [native CPU profile](../performance/wal-direct-native-stages.md). Three rotated repetitions find file-catalog loading at about 54.5% of publishing-backend CPU before compaction and 22.4% afterward. Measured PostgreSQL-side CSV callbacks and `jsonb_populate_record` together are around 0.6–1.0% in this narrow mixed workload. The native process-CPU denominator excludes engine CPU and other PostgreSQL processes; these are not percentages of total sustained-run CPU.

This establishes a concrete metadata target. Engine-side CSV parsing versus Parquet encoding/upload, broader JSON processing and wide/bulk workloads remain unseparated. Continue the following measurements where coverage is missing; do not repeat the already-completed backend attribution as if nothing were known.

Use the existing native SQL path as the control. Add opt-in diagnostic instrumentation around the actual hot branches:

- Worker decoding, JSON serialization and request preparation.
- PostgreSQL JSON-to-row reconstruction and statement execution.
- Native CSV serialization: rows, output bytes, flush count and elapsed time.
- Engine CSV reading/conversion and Parquet encoding/upload.
- File-catalog reads/pruning, native lock waits, metadata publication and COMMIT.

Use CPU profiling or separate process/cgroup counters where needed to distinguish CPU from waits. Nested wall timers overlap: do not add CSV conversion, apply and COMMIT timings as if they were independent CPU costs. Separate temporary bytes written from physical disk I/O; page cache can make a temporary-file path appear inexpensive in short runs.

Retain an uninstrumented control to quantify instrumentation overhead. No result should claim CSV is the bottleneck merely because the source contains a CSV intermediate. Existing [metadata/maintenance profiling](../performance/wal-direct-publication-profile.md) and [sustained-load results](../performance/wal-direct-sustained-maintenance.md) already identify other material costs.

### 2. Prototype the smallest replacement

Current measurements favor Option A’s repeated metadata work first. Choose Option B for a supported scalar INSERT subset, or a restricted INSERT-only slice of Option C, only if additional engine/bulk profiling demonstrates a material conversion cost. Keep the original path selectable. Use the native writer/publication APIs for metadata and commit; do not introduce a custom Iceberg commit implementation in the first prototype.

The [selective-statistics experiment](../performance/wal-direct-selective-stats.md) now tests a small Option A change: project mutation catalog statistics to the native pruner's referenced columns while retaining fresh reads and the original file locks. Three paired fixed-batch comparisons show a modest saving before compaction and near-flat results afterward. Sustained maintenance qualification is recorded in that report; this does not implement a typed handoff or metadata cache.

First check that the replacement really bypasses CSV on the intended branch, using counters or tracing. A typed interface that eventually serializes back to the same CSV path has not demonstrated the intended removal. Also verify that it does not replace bounded temporary files with unbounded memory buffering.

### 3. Run matched performance fixtures

For each experiment compare a fresh baseline and candidate with identical runtime/native sources except for the candidate, storage images, source data, publication limits and observer settings. Change one mechanism at a time. Keep maintenance policy constant; do not compare a CSV candidate with coordinated maintenance against a baseline without it and attribute the combined gain to CSV removal.

Cover these shapes:

| Shape | Purpose |
| --- | --- |
| Small INSERT-only transactions with matched coalescing | Measure fixed costs and final-file/request counts |
| One transaction with 1,000, 5,000 and 20,000 rows per table | Match the existing bulk sizing study and expose buffering/conversion costs |
| Narrow and wide payloads, including escaping-heavy text, bytea and precise numeric/JSONB values | Exercise representation cost and exact type fidelity |
| Mixed INSERT/UPDATE/DELETE, repeated keys and TRUNCATE | Measure the supported mutation path and verify any grouping fallback |
| Large streamed transactions with several chunks and subtransaction aborts | Confirm bounded handoff and replay behavior |

Use at least three fresh paired repetitions for short performance cases, reversing baseline/candidate order. Report individual results and ranges, not only the best run. Predeclare which metric the candidate aims to improve and its acceptable memory, latency and object-request tradeoffs before examining results.

Record total PostgreSQL-plus-engine CPU-seconds, worker CPU/RSS, application commit time, sampled publication-lag bounds, final drain, realized batch distribution, generated/retained WAL, temporary bytes and I/O, cgroup memory events, file counts, object requests/bytes and exact final row hashes. Include source writes and maintenance in total-cost measurements, with the same exclusions as the existing studies. A failed run has no completed-workload CPU total.

Where the native handoff changes, run both journaled and direct controls to distinguish common writer savings from direct-worker-specific savings. This also checks that improving the direct prototype does not regress the supported journal path.

### 4. Qualify failures before sustained load

Run transaction rollback and native crash cases before upload completion, after upload but before publication commit, and after commit before feedback. Add lost responses, restart/replay, storage outage, cancellation, insufficient temporary disk/memory, and retry exhaustion as applicable to the changed handoff. Verify exact rows, unchanged checkpoints/feedback on abort, safe replay floors, and eventual orphan cleanup.

If Option D is attempted, explicitly test worker-generated files uploaded before a crash, crash during native registration, mismatched schema/field IDs and duplicate registration. Successful upload or readable Parquet alone is insufficient qualification.

### 5. Repeat sustained maintenance tests

Only after functional/recovery checks and short matched measurements justify the candidate, repeat the same sequential 15-minute workloads at 6 and 8 transactions/second, with fresh volumes, the existing CPU/memory/no-swap limits, and maintenance enabled. Retain failed envelopes and compare backlog trajectories as well as final drain. Follow with longer soaks and broader contention before making production capacity claims.

## Efficient investigation of late-run slowdown

The [reader/load qualification](../performance/wal-direct-selective-repeat.md)
owns the observed failures. Investigate the late slowdown with bounded,
automated experiments rather than interactive log polling:

1. **Reuse existing telemetry first.** Run
   `tools/analyze_late_publication.py RESULT --output ANALYSIS.json` once.
   It writes JSON and a six-row Markdown report covering publication rate,
   backlog, per-service CPU deltas, process PSS, file cache, memory-limit events,
   file counts and sampled waits. The existing hour shows roughly 8 TX/s early
   and 6.7 TX/s late, alongside engine memory-limit/reclaim events. Mean CPU
   remains below either one-core quota; bursts/throttling remain unmeasured.
   This is correlation, not a proven cause or a completed-workload CPU total.
2. **Run one decisive control.** Use the corrected v17 runtime for one hour at
   8 TX/s with readers off. Keep source data, maintenance, CPU/RAM/no-swap caps,
   telemetry and the 90-second drain deadline unchanged. The unattended runner
   checks all seven executable harness hashes and image/native identities
   against the previous reader run before comparing outcomes.
3. **Choose the next experiment from that result.** If similar late growth
   persists without readers, focus on catalog/maintenance and memory behavior.
   If it disappears, isolate reader/session memory with one controlled reader
   lifecycle experiment. Add CPU-throttle, I/O or memory-stall counters only
   when existing data cannot distinguish the remaining hypotheses, and use
   identical collectors in subsequent comparisons. Use short early/late native
   profiling windows only if attribution still needs them.
   Small or ambiguous differences require one reversed-order confirmation
   before treating them as an optimization target.
4. **Keep agent involvement bounded.** Logs stay on disk. The job writes
   `status.json` at start, every ten minutes and exit, then automatically emits
   `analysis.json`, `analysis.md` and the same analysis for its baseline. Review
   startup validity and the final summary; inspect raw logs only on an invalid
   run or a specific unresolved question. No periodic model-driven log tails.

Run `tests/local_iceberg/wal_direct_late_job.py --baseline RESULT --readers off`
with the same three pinned image environment variables as the qualification.
On macOS, wrap it with `caffeinate -i`. `--smoke` uses 300 transactions to check
the runner before spending an hour. Each job has a 70-minute wall budget,
normal failure cleanup and a distinct `passed`, `drain_timeout` or `invalid`
outcome. A timeout remains a failed load envelope; counters from its observed
windows must not become a completed-workload CPU comparison.

The 22 November no-reader control also misses its deadline (28,297/28,800
published), with late throughput about 7.26 TX/s. Readers therefore contribute
to the observed pressure but are not necessary for the late slowdown.

The next single-factor control uses that no-reader run as its baseline and
raises only the engine container ceiling from 2 to 3 GiB:
`wal_direct_late_job.py --baseline RESULT --readers off --engine-memory-mib 3072`.
The engine's 1536-MB internal query limit, both one-core quotas, PostgreSQL's
512-MiB cap, no-swap policy, maintenance and deadline remain unchanged. A generated
Compose overlay and its hash are retained; the inherited post-run memory-cap
assertion checks the declared new ceiling, while telemetry remains unmodified.
The controller's experiment policy is versioned separately from the frozen
measurement dependencies.

If memory-max events disappear and late throughput recovers, confirm the
memory-pressure hypothesis before selecting a cache/resource change. If events
disappear but throughput still falls, target maintenance/catalog work next.
If process memory simply grows into the new ceiling, investigate retention or
cache lifetime rather than treating more RAM as a fix. The runner emits one
`comparison.md` alongside the individual reports and updates final published
counts in `status.json`; no live log review is needed.

The 3 GiB control recorded zero engine memory-limit events, yet averaged
7.07 TX/s in the last ten minutes (2 GiB: 7.26) and missed the drain deadline
at 27,993 of 28,800 transactions. Offline analysis found that median native
vacuum elapsed time rose from 0.27 to 9.22 seconds on mirror A and from 2.42
to 7.93 seconds on mirror B, comparing each table's first and last quarters
of completed vacuum events. Both tables show a similar increase in the 2 GiB
run. The peak summed file count at 3 GiB reached 1,285 during minutes 20–30
and stayed at 1,157 in each subsequent ten-minute window. These are local
observations. Vacuum wall time includes waiting, and file peaks do not measure
how many catalog entries each mutation examines.

Collect short publishing-backend CPU samples before and after the slowdown
on the same selective-statistics and snapshot-repair runtime. Measure catalog
CPU seconds and entries examined per published transaction alongside vacuum
elapsed time and lock waits. The existing fixed-batch stage fixture disables
autovacuum, so reuse its counters in the offered-load fixture for this
comparison. Retain the 3 GiB result locally under SHA-256
`5e9b3d4771719eaafbb6b32fb4e20ec4363b7d374bec5e47c67957b76247799b`.

## Decision

First measure conversion costs alongside metadata and maintenance, then select the smallest change supported by those measurements. Prefer a shared native typed handoff if CSV accounts for a material cost and the replacement preserves bounded resources and existing native commit semantics. Consider a broader change-batch API only if JSON/per-operation execution remains expensive enough to justify its additional correctness surface. Worker-owned Parquet generation is a later option with a substantially larger integration burden.

No replacement write interface is selected here. The profile bounds measured PostgreSQL-side CSV formatting cost in one narrow mixed workload. It does not isolate engine-side CSV parsing or establish a speedup from any proposed typed interface. The selective-statistics prototype evaluates the existing native path separately.
