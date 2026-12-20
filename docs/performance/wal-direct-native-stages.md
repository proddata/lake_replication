# Native CPU and elapsed-time profile of coordinated direct publication

The measured PostgreSQL-side row conversion and CSV formatting are small in this narrow mixed workload. Repeated file-catalog loading remains the largest measured publishing-backend CPU stage. This supports investigating native mutation metadata work before selecting a CSV or typed-handoff replacement.

[Compact results](../evidence/2026-11-16-wal-direct-native-stages.json) retain three rotated comparisons per mode, per-run results, stage summaries, runtime/source identities, validation and excluded probes. No production implementation or release prerequisite changes.

## Method and boundaries

Nine fresh ARM64 fixtures compare the uninstrumented coordinated v14 runtime, the diagnostic child with stage clocks disabled, and the same child with clocks enabled. Order rotates baseline/disabled/enabled, disabled/enabled/baseline, enabled/baseline/disabled. Each fixture prequeues 16 publications of 32 source transactions: eight growth windows, four before compaction, manual native VACUUM, and four afterward. Each source transaction inserts four rows per table; subsequent transactions also update/delete prior keys. Tables have bigint/text columns and 256-byte text payloads.

CPU/RAM/no-swap limits match the existing fixed-batch profile. Native table autovacuum is disabled to isolate file growth; this is not the concurrent-maintenance offered-load test or a capacity qualification. The [earlier profile](wal-direct-publication-profile.md) describes the shared SQL timing wrappers and compaction intervention.

Private wrappers call the original native functions with their original arguments/results. Two clocks measure monotonic elapsed time and PostgreSQL-backend process CPU. Inclusive stages nest. Self counters subtract nested instrumented calls, so an engine wait is not counted again as parent self work. The whole-backend timer starts inside publication and ends at sink-backend exit after COMMIT. Counter stacks must close, and failed/incomplete profiles are rejected.

JSON row reconstruction is measured through a private polymorphic wrapper calling the actual `jsonb_populate_record` implementation with the same call frame. Both disabled and enabled modes use that wrapper; the baseline uses the original function directly. Null/type/precision/bytea/timestamp/escaping checks run before measurement. This measures typed row reconstruction, not all JSON processing: incoming SQL/JSON parsing before the publication timer and worker envelope construction are separate costs.

**The CPU-share denominator below is the publishing PostgreSQL backend.** It excludes pgduck and other PostgreSQL processes. Cgroup CPU measurements are retained separately and include observers. Source writes are prequeued outside the publication interval. These figures cannot be applied as percentages of the previous 589-second sustained-run total.

## Publishing-backend CPU

Values are medians across three instrumented fixtures. Within each fixture, shares use summed self-stage CPU divided by summed backend CPU over its four measured windows per phase.

| Measured stage | Before compaction | After compaction |
| --- | ---: | ---: |
| File-catalog loading | 54.47% | 22.39% |
| File pruning | 5.80% | 5.61% |
| Native metadata changes | 5.34% | 10.59% |
| CSV row formatting, buffer writes, startup and shutdown | 0.46% | 0.84% |
| `jsonb_populate_record` | 0.095% | 0.17% |
| Outside instrumented native stages | 15.35% | 26.35% |

Other measured stages, including mutation preparation, deletion handling and engine client work, account for the remainder; the table is not an exhaustive list. The unattributed category includes SQL/executor/PLpgSQL work, guards and other native work. It must not all be labeled JSON conversion.

Median publishing-backend CPU per 32-transaction window is 1.137 seconds before compaction and 0.609 seconds afterward. Catalog loading alone consumes about 0.592 and 0.135 CPU-seconds respectively. Each measured window performs **128 locking catalog loads**, plus two additional non-locking reads observed through COMMIT. This confirms that the metadata cost is actual CPU work, beyond the elapsed-time hotspot already measured.

The fixture observes 1,024 JSON row-reconstruction calls and 448 CSV data rows per measured window. Logical CSV output is 101,952 bytes, including headers/newlines and deletion-position CSV. JSON reconstruction consumes about 1.1 ms CPU per window before compaction; row-formatting and buffer-write self CPU together are below 1 ms. These small counters include clock overhead. CSV constructor/destructor bookkeeping beyond the measured callbacks remains outside this group. Logical temporary bytes are not physical disk I/O; this small input is cache-friendly.

## Elapsed time and engine work

The result-wait stage takes about **1.08 seconds elapsed before compaction** and **1.04 seconds afterward**, with only about 10 ms of PostgreSQL-backend CPU. Wall minus backend CPU includes engine execution, IPC, scheduling and quota effects; it is not an isolated object-storage wait measurement.

The `ConvertCSVFileTo` region takes about 0.55 seconds elapsed per window before compaction. It includes query construction, engine CSV reading, Parquet writing/statistics and storage operations. Copy-on-write deletion takes about 0.42 seconds through its engine/native pipeline. These inclusive durations overlap result waits and must not be added together or presented as removable CSV overhead.

Engine-side CSV parsing versus Parquet encoding/compression and storage remains **unseparated**. The measurements do not establish that removing CSV end to end is worthless; a typed/batched interface could affect engine setup and query counts too. Wide/escaping-heavy and large INSERT-only batches can have different conversion costs and still need separate profiling.

## Diagnostic overhead

The controls quantify the diagnostic image and SQL-wrapper changes as well as clock overhead. Values below are medians of three paired percentage changes in each rotated round:

| Enabled versus disabled counters | Before compaction | After compaction |
| --- | ---: | ---: |
| Publication wall time | +3.17% | -2.35% |
| PostgreSQL-plus-engine cgroup CPU | +1.82% | -1.69% |

Before compaction, enabled versus the uninstrumented baseline has a +2.85% median wall-time change, with individual changes from +1.17% to +7.10%; cgroup CPU changes range from -1.60% to +6.31%. Disabled-versus-baseline differences also vary. Negative changes after compaction are observed variation, not evidence that timers improve performance. No zero-overhead or statistically significant optimization claim is made. The ranking and orders-of-magnitude gap are consistent across the three instrumented runs.

## Validation and retained artifacts

There are **381 passing checks**: 162 across nine matched fixtures, 28 in the final instrumentation validation, and 191 default-worker/direct/coalescing/streaming/snapshot/real-crash regressions. Accepted fixtures compare exact source/mirror contents, preserve the checkpoint through compaction, use one publication per fixed batch, close their counter stacks, observe no OOM kills and clean up private volumes. Repository checks, Python compilation and diff checks pass. The vendor checkout stays clean.

Three preliminary probes are excluded from the comparison and retained separately. An early assertion expected 128 total metadata reads rather than distinguishing two COMMIT reads; a preliminary counter version lacked the final subdivision; and a discarded fmgr-hook diagnostic crashed its private PostgreSQL fixture with SIGSEGV. The accepted image contains the typed passthrough wrapper instead of that hook. The discarded failure is not attributed to production native code.

Raw results, counter windows, logs and captured diagnostic sources are packaged locally at `.qualification/native-stage-profile-20261116.tar.gz`; the compact result records its SHA-256 and individual raw-result digests. This archive is **local-only and not uploaded**. Publish it to durable artifact storage before treating the report as externally reproducible release evidence. The normal checkout contains only the compact summary.

## Next work

Prioritize the native mutation metadata path: reduce repeated loading/decoding and pruning work while preserving transaction-local visibility and native file-locking semantics. Profile any candidate on this coordinated runtime, requalify exact rows and recovery, then repeat matched comparisons. The current data does not justify selecting a CSV replacement solely to reduce PostgreSQL-side formatting CPU.

Separately measure engine operators and wider/bulk input shapes before deciding whether a typed handoff has enough benefit to justify its additional correctness surface. The existing 8/second sustained configuration remains a failed load envelope; these fixed prequeued batches do not change that conclusion.

See [instrumentation and reproduction](../../experiments/wal_direct/stage_profile/README.md). Run `make local-iceberg-wal-direct-stages` only with the selected diagnostic image and `WAL_DIRECT_PRELOCK=1`; it is not a default qualification target.
