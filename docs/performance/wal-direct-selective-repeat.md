# Repeat selective statistics on the same runtime

Status: completed, 22 November 2026. All three short enabled cases pass; the
original reader soak fails. A separate native repair prevents the observed
split read in targeted tests and throughout a corrected one-hour run, but
that run misses its drain deadline. The one-hour 8/second envelope remains
unqualified. This report follows the
[initial selective-statistics experiment](wal-direct-selective-stats.md), whose
8/second candidate passed against a historical control that failed. Fresh
same-image repetitions test whether that difference is repeatable.

[Compact outcomes and provenance](../evidence/2026-11-22-wal-direct-selective-repeat.json)
retain both failed soaks, the original pairs and the separate snapshot-repair
diagnostics/regressions. Full captures are local-only in
`.qualification/native-reader-qualification-20261122.tar.gz`.

## Protocol fixed before measurement

Six fresh fixtures use the uninstrumented selective v16 runtime. Each offers
7,200 mixed source transactions at 8/second for 15 minutes, then allows the
existing 90-second drain deadline. Pair order is off/on, on/off, off/on.
`lake_direct.selective_stats` is set explicitly and verified in new sessions;
image IDs, native source/library markers and executable harness hashes are
retained. Neither variant changes the application writes or commit boundary.

Both retain coordinated target locks, 32-transaction/one-second coalescing,
four inserted rows per table per source transaction, subsequent UPDATE/DELETE,
256-byte text and the same pinned object-storage images. Native autovacuum
uses a 20-second interval. PostgreSQL has one CPU and 512 MiB; pgduck has one
CPU and 2 GiB with a 1536-MB internal query budget. Swap is disabled. Cases run
sequentially without competing qualification or global cache clearing.
The local macOS sequences run under `caffeinate -i` to prevent sleep during
measurement; permanent power settings are unchanged.

Compare completion, sampled backlog and p95 publication-lag upper bounds,
drain, CPU, memory/OOM events, WAL and exact final rows. Total CPU comparisons
require both cases to complete. A failed control's partial CPU is not a
completed-workload total. Drain timeouts are retained; unexpected failures stop
the sequence. All completed cases must have identical final row hashes.

The predeclared gate for a longer soak requires:

- All three enabled cases pass.
- At least two pairs favor enabled completion over a control drain timeout,
  or both lower sampled p95 lag and lower maximum backlog.
- For completed pairs, enabled total CPU stays within 10% of its control.

This is a descriptive experiment gate, not a statistical significance test.
The complete runner protocol and its decision are retained with the results.

## Paired outcomes

All three enabled cases pass with exact rows, while all three disabled cases
miss the 90-second drain deadline. The predeclared gate passes in all three
pairs, including the reversed-order pair.

| Pair | Off outcome / last sample | Off peak backlog | On outcome | On peak backlog | On drain, seconds | On p95 lag bound, seconds | On total CPU seconds |
| --- | --- | ---: | --- | ---: | ---: | ---: | ---: |
| 1, off first | Timeout; 6,721 / 7,200 | 1,130 | Exact 7,200 | 70 | 5.60 | 9.21 | 756.56 |
| 2, on first | Timeout; 6,955 / 7,200 | 772 | Exact 7,200 | 71 | 3.85 | 9.26 | 753.48 |
| 3, off first | Timeout; 6,596 / 7,200 | 1,135 | Exact 7,200 | 65 | 2.38 | 8.42 | 695.15 |

All six cases record zero confirmed deadlock retries and no OOM kills, and
clean up their private volumes. Image/native identities and all seven
executable harness hashes are the same. The
failed controls have no completed-workload CPU or p95-lag comparison. All
completed cases have identical final row hashes.

These repeated completion/backlog differences support a better bounded
8/second load envelope with the flag enabled. None of the controls completes,
so there is no matched completed-workload CPU percentage to report. The prior
6/second historical comparison still has slightly higher total candidate CPU;
these results do not establish a universal CPU reduction.

## Original concurrent-reader soak: failed

The gate passed. On 22 November the v16 candidate is offered 28,800 mixed source
transactions at 8/second over one hour with the same maintenance and resource limits. One
persistent reader compares counts, ID sums and updated-row counts across the
two mirrors in one statement. It runs five seconds after the previous read,
with a five-second statement timeout. Failed/inconsistent reads fail the
fixture; full exact source/mirror equality is checked at the end.

Reader CPU, storage operations and contention belong to this workload. Do not
compare it as though it were a no-reader paired case. The prior 300-transaction
reader smoke passes 28 checks, including eight consistent snapshots, with no
reader failures; its longest query is about 71 ms. The smoke is a harness
validation, not a throughput result.

The paired runs and soak occur on different days. The soak uses the same
cached image ID and executable harness bytes; the final summary checks both.
It is a separate contention/stability workload, not another matched CPU pair.

The run stops after about **25 minutes and 12,102 source commits** when reader
query 298 returns false for the cross-table invariant. Its last resource sample
publishes 12,026 transactions. Both heaps have 36,308 rows in the failure
diagnostic, and no OOM kill occurs. The failed run has no completed-workload
CPU total and never reaches final source/mirror row verification. It is not a
passing one-hour qualification.

## Isolate the reader failure

A native-only writer commits matching epochs to two heaps and two mirrors in
one transaction, without a WAL publisher and with selective statistics off.
The exact Boolean soak query reproduces a split read on v16 and the coordinated
v14 baseline. A detailed query also observes epoch 22 in A and 23 in B within
one SQL statement. Ordinary heap controls remain consistent; after writing
stops, both mirrors match their heaps exactly. A repeatable-read control
completes 500 reads without a mismatch. These findings identify a native reader
visibility issue that predates the statistics optimization; they do not prove
data corruption in the interrupted original soak.

The native scan preparer reacquires transaction snapshots at READ COMMITTED.
The separate [read-snapshot experiment](../../experiments/wal_direct/read_snapshot/README.md)
uses the caller's active statement snapshot for read-only scans. Mutation
result-relation scans retain their original fresh-snapshot behavior. The fix
is gated by a private parameter in v17 and changes no packaged prerequisite.

With that flag enabled, targeted 2,000-read cases remain consistent, while
the same image with the flag off reproduces the split read. The candidate also
passes 299 journal/direct regression checks and 21 real-server-crash checks.
The v16 performance pairs do not constitute a CPU comparison of this changed
native runtime.

## Corrected reader soak: consistent reads, failed drain

The guarded v17 runtime receives all 28,800 source transactions. Across the
run and drain there are **723 consistent cross-table reader checks**, with no
mismatch or query timeout. Reader elapsed time has median 90.5 ms, p95 189.0 ms
and maximum 883.8 ms. There are zero confirmed deadlock retries, no OOM kills
and no swap use. Both services reach their configured cgroup memory boundaries.

Publication falls behind during the second half. Maximum sampled backlog is
**1,829 transactions**. The last frontier observation is **27,483/28,800** at
the failed 90-second drain deadline. Both source heaps contain 86,402 rows in
the failure diagnostic. This run has no completed-workload CPU total or final
source/mirror row comparison; consistent readers do not make it a passing
load-envelope qualification.

| Write interval, minutes | Median backlog | Peak backlog | Peak sampled PostgreSQL PSS, MiB | Peak sampled engine PSS, MiB |
| --- | ---: | ---: | ---: | ---: |
| 0–10 | 40 | 71 | 134.2 | 408.3 |
| 10–20 | 62 | 157 | 153.4 | 988.4 |
| 20–30 | 53 | 138 | 166.7 | 1,118.1 |
| 30–40 | 337 | 607 | 187.4 | 1,211.5 |
| 40–50 | 784 | 1,021 | 215.6 | 1,261.1 |
| 50–60 | 1,364 | 1,823 | 234.8 | 1,301.4 |

These bins use resource samples while source commits are still being offered;
drain observations are excluded. PSS is sampled process memory, distinct from
cgroup memory including file cache. The lifetime cgroup peaks reach roughly
512 MiB and 2 GiB, with small page-sized accounting overshoots and reclamation
events, rather than OOM kills.

Native maintenance completes 216 table-vacuum events, with 210 observed
file-count decreases. Median elapsed vacuum time is 7.33 seconds, maximum
14.15 seconds; the first and last quarters of completed events have medians
2.68 and 8.97 seconds. These elapsed durations can include waits and quota
effects. Their growth and rising memory/backlog identify a follow-up profiling
target, not an isolated CPU attribution or proof of one cause.

## Decision

Keep both native changes experimental. The statistics projection has a
repeatable short-run completion benefit. The read-snapshot repair addresses
an independently reproduced visibility defect and preserves bounded
journal/direct/recovery checks. Next profile the late-run catalog, maintenance
and memory behavior on the corrected runtime before changing resource limits
or claiming sustained capacity. Exact packaged-runtime and broader query/schema
qualification remain open in [release gate G3](../roadmap/release.md).

## Reproduction and limits

See [the experiment instructions](../../experiments/wal_direct/selective_stats/README.md#same-image-repetitions-and-reader-soak)
and [the repeat runner](../../tests/local_iceberg/wal_direct_selective_repeat.py).
Raw captures remain outside the normal checkout. The compact evidence records
the individual results, runtime/source identities, failed envelopes and raw
archive digest. The archive is local-only until uploaded to durable artifact
storage; this is local experimental evidence.

This is local ARM64 qualification of narrow scalar tables and the local native
catalog. It does not promote the prototype into release prerequisites or
establish general partition/schema support, production capacity, failover or
power-loss behavior. Even a one-hour soak is shorter than production
qualification and cannot substitute for longer contention/recovery coverage.
