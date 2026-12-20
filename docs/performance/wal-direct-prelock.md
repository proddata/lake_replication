# Acquiring native table locks before direct publication

This experiment addresses the native maintenance lock cycle found in the
[15-minute baseline](wal-direct-sustained-maintenance.md). The optional direct
publisher acquires each mapped target's existing native update lock before
writing any target metadata. Whole-publication deadlock retry remains enabled.

## What changes

Native compaction holds a per-table update lock while changing file metadata.
The baseline publisher can INSERT first, modify metadata, and later request that
lock for UPDATE/DELETE. Compaction can then wait for the publisher transaction
while the publisher waits for compaction. The observed advisory lock belongs to
native lock class 101 and the target relation, rather than a global COMMIT lock.

A private SQL bridge calls the existing native `LockTableForUpdate` function.
An optional `apply_payload` wrapper first applies the existing target
eligibility/DDL guard, then acquires all frozen mapping targets in ascending OID
order. Only then does the original apply function run with its existing schema
checks and change order. It acquires the complete target set even if a streamed
chunk only mentions one table. The native transaction locks persist across
chunks until COMMIT or rollback. No source transaction is acknowledged earlier.

The bridge is superuser-only, with PUBLIC execution revoked. It is exposed only
by explicitly installed experimental SQL in a child image, not by production
extension migrations. The image retains source/library hashes and rejects an
unexpected native source hash during build. Native compaction and INSERT
functions themselves are unchanged. Default workers and the release prerequisite
patchset do not enable this wrapper. The vendor checkout stays clean.

This moves waiting before publication writes and can avoid wasted abort/replay
work. It also serializes pure INSERT publications against compaction and can
lengthen waits. It does not guarantee a throughput improvement, eliminate all
possible deadlocks, or establish compatibility with arbitrary external writers.
Snapshot copying remains unchanged; subsequent direct publication can use the
wrapper. Managed direct ownership, production privileges and native upgrade
compatibility remain separate gates.

## Qualification method

The targeted fixture holds the higher-OID target's native lock, then starts a
publication that writes the lower-OID target first. It checks that the publisher
already owns the lower native lock but has not written either target, that file
metadata remains lockable, and that checkpoint/feedback remain unchanged.
Buffered and multi-chunk streamed cases must finish exactly with zero retries
after the held lock is released, then release their transaction locks. The
fixture also checks access control for the private bridge.

Retry, batching, streamed replay, snapshot, default-worker and real native crash
fixtures run before sustained comparisons. They retain the distinction between a
confirmed COMMIT abort and an unknown outcome after transport loss.

The candidate repeats the baseline's sequential 15-minute mixed write phases at
6 and 8 source transactions/second on fresh private volumes. Batching, native
20-second maintenance, one-CPU budgets, 512 MiB PostgreSQL/2 GiB engine limits,
no swap, resource observers and 90-second drain deadline remain the same. Each
rate has one run per configuration; any difference is descriptive, not a
statistical or production capacity claim.

## Results

[Retained evidence](../evidence/2026-11-16-wal-direct-prelock.json) records **398 passing native checks**: 348 checks across 11 correctness/default-worker/crash fixtures, 25 for the short 8/second pilot, and 25 for the full 6/second run. All accepted fixtures clean up successfully. The full 8/second run is a retained failed capacity test and contributes no successful full-publication qualification. `make check`, Python compilation and diff checks pass. All vendor sources remain unchanged.

### Fifteen minutes at 6 transactions/second

Both configurations publish all 5,400 source transactions with exact final rows; source/mirror row hashes also match across configurations.

| Measurement | Baseline v13 | Opt-in prelock v14 |
| --- | ---: | ---: |
| PostgreSQL CPU-seconds | 478.10 | 379.30 |
| Engine CPU-seconds | 199.56 | 209.73 |
| Total database/engine CPU-seconds | 677.66 | 589.03 |
| Sampled p95 publication-lag upper bound | 43.52 s | 6.15 s |
| Maximum sampled backlog | 294 transactions | 35 transactions |
| Final drain | 11.83 s | 1.12 s |
| Foreground deadlock retries | 11 | 0 |
| Native vacuum events | 74 | 82 |
| Longest logged vacuum duration | 42.29 s | 2.61 s |
| Maximum sampled current files, both mirrors | 1,099 | 593 |
| Observed object requests | 90,578 | 91,272 |
| Final publications, excluding warmup | 301 | 363 |

Total CPU falls by **88.64 seconds (13.08%)** in this local comparison. Engine CPU rises by 10.17 seconds while PostgreSQL CPU falls by 98.80 seconds. Maintenance scheduling, file counts and publication grouping also change, so this does not isolate only deadlock-replay cost. Object requests and publication count increase; the candidate does not improve every metric.

Both PostgreSQL configurations reach their 512 MiB cgroup memory boundary without OOM events or kills. Prelock engine lifetime peak is about 1,161.6 MiB, below its 2 GiB cap; swap remains disabled. Lower CPU and lag do not establish production memory admission or a low-latency SLA.

### Fifteen minutes at 8 transactions/second

Both configurations fail the 90-second final-drain deadline after all 7,200 source commits. The candidate has **zero foreground deadlock retries**, compared with 45 in the baseline, but backlog still grows during offered writes. Its maximum sampled backlog is **1,416 transactions**, versus 1,657 in the baseline. The last resource samples show **6,319** and 5,959 publications respectively at roughly 989 seconds; these are observations, not separately verified final checkpoints. No final exact-row comparison completes for either failed run.

Candidate CPU through post-failure diagnostics is 768.94 PostgreSQL plus 223.76 engine seconds (992.71 total). Baseline is 722.42 plus 217.92 seconds (940.34 total). Different amounts of work are published and diagnostic windows include worker termination, so these are **not completed-workload CPU comparisons**. Both retain reserved WAL history at failure and clean up their private volumes; no OOM event or kill occurs. The candidate reaches the PostgreSQL memory boundary too.

The earlier 1,200-transaction pilot at 8/second passes with exact rows and no retries, but its 150-second write phase does not predict the longer outcome. The full test demonstrates why the pilot is insufficient as a sustained-rate qualification.

## What remains

The candidate avoids the observed maintenance deadlocks in these loads and materially improves the bounded 6/second result. It remains an opt-in experiment, with retry retained for other confirmed aborts. It does not qualify 8/second or production lifecycle/upgrade behavior.

The next optimization target is repeated native file metadata work for mutations, measured in the earlier publication profile. This wrapper deliberately leaves the original mutation implementation and change order intact; it does not reduce the number of those catalog loads. A further experiment should instrument that hot path on the coordinated runtime, reduce measured metadata work, and repeat exact-row/recovery checks before rerunning the same load rates. Raising retry budgets or extending the drain deadline would not establish stable throughput.

An initial lock-fixture trial requested a 128-byte streamed chunk limit, below the existing 256-byte minimum, and failed waiting for a worker that had rejected that setting. The corrected fixture uses 256 bytes and passes both paths; no runtime limit was changed. The failed trial and cause are retained in the evidence separately from accepted checks.

## Reproduce

See the [candidate image instructions](../../experiments/wal_direct/prelock/README.md)
and select the pinned storage images from the recovery report:

```sh
export PUSH_PG_LAKE_IMAGE=lake-local-iceberg:wal-direct-prelock-v14
export WAL_DIRECT_PRELOCK=1
make local-iceberg-wal-direct-prelock-test
python3 tests/local_iceberg/wal_direct_maintenance.py --transactions 5400 --interval .16666666666666666
python3 tests/local_iceberg/wal_direct_maintenance.py --transactions 7200 --interval .125
```

Fixtures retain the native marker and exact loaded harness inputs, and remove
private volumes on completion. The environment flag selects private test SQL;
it is not a production subscription setting.

## Managed selective prelock

The managed experiment uses the same native class-101 lock, scoped to a disposable managed subscription. The ordinary publisher authenticates the worker generation and validates the durable stream boundary before dispatching writes. The experimental wrapper checks the generation and frozen target ownership, then applies the existing local Iceberg relation guard. It takes class-101 locks in ascending target OID order for relations with UPDATE or DELETE effects in the bounded payload. The worker reaches the apply path through the regular SECURITY DEFINER publication entry point, whose owner can execute the private bridge. The original apply function, receipt and feedback path still run.

The pinned source establishes the following lock orders for the local catalog.

| Path | Order |
| --- | --- |
| INSERT | The foreign modify path writes the data file and applies file-catalog changes at the end of the statement. Tracking Iceberg metadata changes locks the catalog row for the target. The INSERT path can reach these steps without class 101. |
| UPDATE and DELETE | The foreign scan acquires class 101 before the mutation scan selects files. The foreign modify path applies file-catalog changes and tracks Iceberg metadata changes afterward. |
| TRUNCATE | PostgreSQL takes an access-exclusive relation lock before the foreign truncate hook removes file entries and tracks the metadata change. The experiment leaves a payload containing TRUNCATE on the ordinary path. |
| Compaction | The compaction loop acquires class 101 before reading candidate files and applying file-catalog and Iceberg metadata changes. Metadata compaction also takes class 101 before recording expiry and manifest operations. |
| Metadata publication | File-catalog changes occur during the write. The tracking function acquires the catalog-row lock while recording the change. The local Iceberg transaction callback consumes remaining tracked changes at pre-commit. |
| Ordered batch | The publisher applies original change order in a single transaction. An early INSERT can acquire a metadata dependency before a later UPDATE or DELETE requests class 101. |
| Grouped batch | The planner folds eligible effects before applying them in a single transaction. The wrapper selects locks from those effects, so an UPDATE folded into an INSERT need not take class 101. Original source commit accounting still uses the original payload. |

The observed transaction-ID wait is consistent with a catalog-row or file-catalog dependency. The incident identifies the holder and the waiter. The specific object remains unknown. The source paths are in [foreign scan and modify](../../vendor/pg_lake/pg_lake_table/src/fdw/pg_lake_table.c), [file changes and compaction](../../vendor/pg_lake/pg_lake_table/src/fdw/writable_table.c), [metadata tracking](../../vendor/pg_lake/pg_lake_table/src/transaction/track_iceberg_metadata_changes.c) and [the transaction callback](../../vendor/pg_lake/pg_lake_table/src/transaction/transaction_hooks.c).

Taking class 101 for all mapped targets also serializes insert-only work with compaction. The selective wrapper leaves pure INSERT batches on the ordinary path. The pinned native source also exports a nonblocking acquisition. Deferring on a busy lock would require releasing all earlier acquisitions and retrying from the same durable boundary without changing the receipt or acknowledging WAL. It needs a bounded delay policy and maintenance progress checks before a measured comparison.

The installed deterministic fixture passed 16 checks with ordered publication. It held the higher target OID lock and observed the publisher holding the lower lock while waiting before writes. Cancellation released its locks and preserved the receipt and feedback. Replay produced exact rows and the original commit count. The fixture also checked worker privileges and rejection of the preceding generation after stop. The grouped behavior above is based on source inspection. The [M3 qualification](../qualification/native-m3-58523e2.md) records the installed candidate. The [managed experiment instructions](../../experiments/wal_direct/prelock/README.md#managed-selective-prelock) reproduce the fixture and the matched ordered comparison.

### Sustained managed comparison

Both pairs use the signed Linux ARM64 native archive and clean fixture checkout at 58523e2. All arms use the same pg_lake overlay image. Only the prelock arms install the subscription-scoped SQL wrapper. Each arm starts from fresh volumes and offers 7,200 mixed source transactions at 8/s to two tables. The publication bounds are one second and 32 transactions. PostgreSQL uses one CPU and 512 MiB, and pgduck uses one CPU and 2 GiB with swap disabled. Native maintenance runs every 20 seconds and the durable-feedback drain deadline is 90 seconds. The second pair reverses the order of the two arms.

The observer samples class-101 locks near each progress sample. Elapsed waits are measured from the recorded wait start to the time of observation. One wait can appear in several samples, and a short wait can pass between samples. Counts include observed maintenance and publication backends. The sampled wait extrema therefore describe what the observer saw during the arm.

All four arms passed 114 checks in total. Each published all 7,200 original commits, matched both source tables exactly and reached a common receipt, replay floor and confirmed flush position for that arm. Final row hashes matched across arms. No OOM events or kills occurred, and all four private projects cleaned up. The [compact evidence](../evidence/2026-12-20-managed-selective-prelock.json) records the installed payload and image identities, per-arm outcomes and raw result digests.

| Measurement | Control 1 | Prelock 1 | Prelock 2 | Control 2 |
| --- | ---: | ---: | ---: | ---: |
| Actual application tx/s | 8.00 | 8.00 | 8.00 | 8.00 |
| End-to-end publication tx/s including drain | 7.63 | 7.97 | 7.94 | 7.98 |
| Client p50 / p95 / p99 (ms) | 1.41 / 4.12 / 6.03 | 1.22 / 3.51 / 5.32 | 1.20 / 3.30 / 4.93 | 1.54 / 4.41 / 6.54 |
| Durable-feedback drain (s) | 43.14 | 3.58 | 6.39 | 2.69 |
| Maximum sampled backlog | 312 | 130 | 80 | 154 |
| Deadlock retries | 13 | 0 | 0 | 8 |
| Waiting class-101 lock observations | 166 | 85 | 113 | 38 |
| Longest sampled elapsed class-101 wait (s) | 20.90 | 5.16 | 3.95 | 5.92 |
| PostgreSQL / pgduck CPU (s) | 469.64 / 202.69 | 531.83 / 195.51 | 587.53 / 200.48 | 380.58 / 202.02 |
| Combined CPU (s) | 672.33 | 727.33 | 788.01 | 582.60 |
| PostgreSQL / pgduck peak cgroup memory (MiB) | 512 / 1,008 | 512 / 997 | 512 / 942 | 512 / 1,022 |
| Peak retained WAL (MiB) | 51.5 | 40.8 | 35.6 | 44.6 |
| Completed maintenance events | 74 | 66 | 62 | 80 |
| Longest maintenance event (s) | 24.72 | 9.96 | 8.05 | 9.00 |
| Peak / final sampled mirror files | 1,709 / 579 | 1,221 / 509 | 1,049 / 521 | 1,669 / 33 |

Prelocking eliminated the observed deadlock retries. It reduced maximum sampled backlog, the longest sampled class-101 wait and application p99 in both pairs. Drain improved in the first pair and increased in the reverse pair. Combined CPU rose 8.2% and 35.3%, driven by PostgreSQL. Maintenance completed on both mirrors in every arm, with fewer completed events in both prelock arms. The final file count depended on when the last compaction finished relative to durable drain.

Keep selective prelocking private and disabled by default. It sustained the measured rate and improved backlog, but the CPU cost and inconsistent drain effect leave adoption open. If ordered contention needs further work, first attribute cumulative wait time and PostgreSQL CPU by publisher and maintenance phase. That would help distinguish longer lock hold times from a change in how much compaction each arm completes. The results cover the bounded ordered workload and leave grouped containment, aged mirrors and other concurrent writers outside this experiment.
