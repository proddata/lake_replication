# Load only the statistics needed by mutation filters

An opt-in native experiment reduces repeated catalog work by loading statistics
for the columns used by a mutation's filters. Across three matched fixed-batch
pairs, total PostgreSQL-plus-engine CPU falls by a median **6.21% before
compaction**, with **6.36% lower publication wall time**. After compaction, the
differences are smaller and vary between runs. These are local ARM64 results,
not production capacity claims. The candidate also completes the previously
failing 15-minute 8/second maintenance workload, with exact rows and a
3.40-second drain. At 6/second, total CPU is slightly higher than the historical
coordinated baseline; this is not a uniform CPU-saving result.

The [same-runtime follow-up](wal-direct-selective-repeat.md) confirms the short
completion advantage in three pairs, then discovers a native READ COMMITTED
reader defect during the longer run. A separate guarded repair keeps readers
consistent through a corrected hour, whose throughput still misses its drain
deadline. The initial 15-minute pass does not establish hour-long capacity.

[Compact results and provenance](../evidence/2026-11-17-wal-direct-selective-stats.json)
retain individual pairs, diagnostics, regression outcomes and both maintenance
envelopes, including the historical failed baseline.

## What changed

The [native CPU profile](wal-direct-native-stages.md) identifies file-catalog
loading as the largest measured publishing-backend CPU stage in this workload.
The baseline loads every column's statistics for every candidate data file,
then prunes using the mutation filter. An ID-only filter does not need the
unrelated text column's min/max bounds.

The v16 child projects the statistics join to the field IDs referenced by the
native pruner's own expression walker. It retains fresh snapshot reads, the
original all-file `FOR UPDATE` subquery, partition metadata, missing-statistics
fallback and native full/partial pruning. It does **not** reduce the 128 locking
catalog loads in a measured batch. It reduces work performed by each load.

Only ordinary scalar restrictions with at most 32 referenced variables are
eligible. Unknown types, whole-row/system references and no-column filters
use the original full load. Read-only scans and COMMIT retain their original
loader behavior. A private database parameter enables the experiment; release
packages, managed subscription options and the vendor checkout are unchanged.

## Matched fixed-batch comparison

Six fresh, uninstrumented fixtures compare coordinated v14 with selective v16.
Order is baseline/candidate, candidate/baseline, baseline/candidate. Each uses
eight growth windows, four before-compaction windows, native VACUUM, then four
afterward. A window publishes 32 source transactions; each transaction inserts
four rows per table and subsequently updates/deletes earlier keys. The two
columns are bigint and 256-byte text. Native autovacuum is off for this test.

CPU is the measured PostgreSQL-plus-engine cgroup delta, including observers;
source transactions are prequeued outside the measured publication interval.
Each cell below is the median of four windows within that fixture. Percentage
reductions are paired by round, then summarized across three pairs.

| Phase / round | Baseline CPU seconds | Candidate CPU seconds | Baseline wall seconds | Candidate wall seconds |
| --- | ---: | ---: | ---: | ---: |
| Before / 1 | 2.8834 | 2.6210 | 3.0873 | 2.8690 |
| Before / 2 | 2.8369 | 2.6808 | 3.0498 | 2.8558 |
| Before / 3 | 2.8289 | 2.6532 | 3.0011 | 2.8574 |
| After / 1 | 2.2997 | 2.3305 | 2.4920 | 2.5111 |
| After / 2 | 2.3546 | 2.2817 | 2.5114 | 2.4982 |
| After / 3 | 2.3250 | 2.2751 | 2.5585 | 2.4866 |

Before compaction, paired CPU reductions range from 5.50–9.10%, and wall-time
reductions from 4.79–7.07%. After compaction, median CPU reduction is 2.15%
(range -1.34–3.10%), and wall reduction is 0.53% (range -0.77–2.81%). One pair
regresses on both metrics. Three pairs support a bounded descriptive result,
not a statistical significance or universal improvement claim.

## Native attribution and correctness

A separate instrumented baseline/candidate pair measures catalog self CPU at
0.5939 versus 0.4075 seconds before compaction, about 31% lower. After
compaction it is 0.1378 versus 0.1486 seconds, about 8% higher. These counters
use publishing-backend process CPU, exclude the engine, and contain profiling
overhead. The candidate adds expression/field-mapping work; the smaller
post-compaction case does not demonstrate a catalog CPU saving.

The dedicated 48-file, three-column probe observes 144 metadata rows for the
full load, 48 for one filter column, and 96 for two. A constant filter returns
to the full load. An independent `NOWAIT` attempt confirms that a file unrelated
to the matching key remains locked until rollback. Exact-row checks cover
multi-column and expression filters, OR/IN/NULL, key changes, own writes within
one transaction, missing key statistics, compaction and unfiltered deletion.

The candidate passes 30 dedicated checks, 72 across six uninstrumented profile
fixtures, 56 across two diagnostic profiles, and 290 regression checks. The
regressions include managed journal scalar/primary-key/full-row identity and
lifecycle cases with the optimization enabled, direct coalescing, streamed
transactions, snapshots, retry/prelock and real server crashes at all three
publication boundaries. These 448 checks precede sustained maintenance testing.
The two maintenance runs add 50 checks, and a final managed journal lifecycle
run on v16 with selective statistics left at its default off setting adds 21:
**519 passing checks** in this experiment. All private fixtures clean up
successfully. Repository checks, Python compilation, documentation links and
diff checks pass; the vendor checkout remains clean.

## Sustained maintenance

The uninstrumented candidate completes the 15-minute, 5,400-transaction run at
6/second with exact rows, all 25 checks passing, zero retries and a 1.13-second
drain. Compared with the previous [coordinated baseline](wal-direct-prelock.md):

| 6/second metric | Coordinated v14 | Selective v16 |
| --- | ---: | ---: |
| PostgreSQL CPU seconds | 379.30 | 370.67 |
| Engine CPU seconds | 209.73 | 228.63 |
| Total CPU seconds | 589.03 | 599.31 |
| Final drain seconds | 1.12 | 1.13 |
| Sampled p95 publication-lag upper bound, seconds | 6.15 | 7.94 |
| Maximum sampled backlog, transactions | 35 | 130 |
| Observed mirror object requests | 91,272 | 91,328 |

Total CPU is **1.75% higher**, despite lower PostgreSQL CPU. This comparison is
one fresh candidate versus a historical baseline, not three counterbalanced
maintenance pairs. Engine work and realized publication/maintenance timing
vary. It does not establish a sustained CPU or latency improvement; the
fixed-batch gain must not be extrapolated to the whole pipeline.

The fresh 15-minute 8/second run **passes all 25 checks**, publishing all 7,200
source transactions with exact final rows, zero retries and a 3.40-second drain.
Maximum sampled backlog is 126 transactions, and the sampled p95 publication
lag upper bound is 14.19 seconds (maximum 18.28 seconds). The earlier v14 run
fails its 90-second drain deadline; its last retained sample publishes only
6,319/7,200. A failed run has no comparable completed-workload CPU total.

The successful candidate consumes **544.02 PostgreSQL + 248.88 engine = 792.90
CPU-seconds**. Application p99 commit time is 8.10 ms, and observed mirror
object requests total 118,421. PostgreSQL reaches its 512-MiB cgroup cap; engine
lifetime peak is about 1.06 GiB within its 2-GiB cap. Neither service records an
OOM kill, and swap remains disabled. There are 62 completed native vacuum
events and 53 sampled file-count decreases during publication.

These runs retain the original one-CPU quota per service, engine internal
1536-MB budget and 20-second native autovacuum interval. They include source
writes, maintenance and observers; exact-row verification follows measurement.
Unlike the fixed prequeued batches, realized publication sizes and maintenance
timing can vary with load. This single historical comparison supports a better
bounded load envelope, not a production capacity limit or a statistically
established causal effect. Repeat the 8/second comparison and extend contention
and soak coverage before promotion.

## Reproduction and next work

See the [private experiment instructions](../../experiments/wal_direct/selective_stats/README.md)
for builds, opt-in controls, matching and failure tests. Raw fixture results,
logs and source captures are retained locally in
`.qualification/selective-stats-20261117.tar.gz`, with its digest in the compact
summary. This archive is **local-only, not uploaded**. Move it to durable artifact
storage before treating this as externally reproducible release evidence.

This is a small improvement to the existing native path. Repeated catalog
loads still remain. Broader contention, schema/partition shapes and longer
soaks need qualification before upstreaming or making this a prerequisite.
Engine-side CSV parsing versus Parquet encoding/upload and wider/bulk workloads
remain separate profiling work.
