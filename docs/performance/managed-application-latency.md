# Managed application latency comparison

This fixture compares application-only, journaled, ordered native and grouped native publication on one PostgreSQL 18.6 instance with pg_lake's local catalog. Each arm installs one opt-in bundle in a fresh Compose project. It offers 7,200 mixed transactions at 8/s with a 20-second Iceberg maintenance interval, then allows up to 90 seconds for final publication and WAL feedback. The PostgreSQL and pgduck services each have one CPU, with 512 MiB and 2 GiB respectively and swap disabled. The transaction SQL and one warmup transaction are the same in every arm. The journaled and native paths use a one-second publication interval and 32-transaction ceiling. The realized batching policies also depend on the worker and the workload.

The [earlier 15-minute pairs](managed-grouped-baseline.md) found that grouped publication raised the median application round trip by about 1.1 ms while consuming less combined CPU. The earlier six-second diagnostics changed both protocol and run order. This four-mode design repeats forward and reverse order within each protocol so that the protocol comparison and order effects can be read independently.

## Installed smoke

The ordinary forward smoke and the single-request reverse smoke each passed 92 checks across four fresh projects with 48 transactions per arm. The mirrored arms published all original commits, produced exact rows and converged WAL feedback in 1.06–3.32 seconds. The earlier sandboxed attempt could not reach Docker and is retained as an infrastructure failure. [Local evidence](../evidence/2026-12-19-managed-application-latency.json)

| Mode | Ordinary client / backend / paired residual p50 (ms) | Single request client / backend / paired residual p50 (ms) |
| --- | ---: | ---: |
| Application only | 4.03 / 2.61 / 1.39 | 3.44 / 1.75 / 1.69 |
| Journaled | 1.93 / 1.12 / 0.76 | 1.25 / 0.48 / 0.82 |
| Ordered native | 2.59 / 1.51 / 0.97 | 1.90 / 0.98 / 1.01 |
| Grouped native | 3.25 / 1.84 / 1.33 | 2.39 / 1.06 / 1.31 |

These six-second write phases pair each protocol with a different order, leaving the earlier sustained latency difference unresolved.

## Short single-request controls

All 16 arms passed under the signed fixture commit `973a60ca54d002826056717ff51f9803cb1b47a5`, with 240 transactions per arm in forward order. The table shows the two native arms' medians. [Local evidence](../evidence/2026-12-19-managed-application-latency.json)

| Control | Ordered client / backend / paired residual (ms) | Grouped client / backend / paired residual (ms) | Grouped minus ordered client p50 (ms) |
| --- | ---: | ---: | ---: |
| Five-second observer | 1.38 / 0.54 / 0.80 | 2.30 / 1.04 / 1.19 | +0.92 |
| Observer off | 1.35 / 0.52 / 0.78 | 2.23 / 1.01 / 1.21 | +0.87 |
| Asynchronous application commits | 1.02 / 0.24 / 0.76 | 1.69 / 0.47 / 1.16 | +0.66 |
| pg_lake autovacuum off | 1.32 / 0.51 / 0.76 | 2.14 / 0.97 / 1.13 | +0.81 |

The gap appeared in every control. Asynchronous application commits reduced both backend medians and narrowed the observed gap. The setting changed commit durability and ran later, when application start lag was also higher. No native arm recorded cgroup CPU throttling or a deadlock retry. Both native maintenance-off arms completed without an observed Iceberg vacuum. These 30-second write phases give one forward repetition per setting. They show the gap can arise without periodic observation, native maintenance, synchronous application commit waits or measured quota throttling. They leave its cause unresolved.

In the observed comparison, grouped published 26 batches of 8–10 application commits. Ordered published 15 batches of 8–18. Combined PostgreSQL and pgduck CPU was 4.66 seconds grouped and 13.95 seconds ordered, with 3.76 MB versus 21.02 MB of generated WAL. Idle-session round-trip medians before the two arms were both about 0.24 ms. The paired residual grew during grouped execution even though its combined CPU, generated WAL and observed drain were lower. WAL timings include worker connections, so the reported client-backend totals do not identify the application's own flush cost.

Grouped client p50 exceeded ordered p50 in each 80-transaction third of all four blocks. Across the native arms, the absolute Pearson correlation between client timing and dispatch lateness was at most 0.18. Dispatch lateness measures wakeup before the timed request. Scheduling during request processing remains possible, as do Docker, psql and backend effects within the paired residual.

## Reproduction

Use the installed ARM64 native bundle built from commit `1102ca035aecdc3b92f1e7c698b9a5bf36a69b68`, with pg_lake commit `8180647d4535fdb1ed223f92f301ba6094a8ec3e`. Set `LAKE_MANAGED_NATIVE_ARCHIVE` and the three `PUSH_*_IMAGE` variables to the bundle and pinned images. The harness records their digests and verifies the archive's source revision, worker binaries, PostgreSQL version and fixture inputs. When the fixture checkout differs from the bundle checkout, pass `--archive-source-revision 1102ca035aecdc3b92f1e7c698b9a5bf36a69b68`. Run one command at a time on a dedicated Docker host. Each full command takes at least one hour.

~~~sh
python3 tests/local_iceberg/managed_latency.py --transactions 48 --naptime 5
python3 tests/local_iceberg/managed_latency.py --transactions 48 --naptime 5 --single-request --order grouped ordered journaled application
python3 tests/local_iceberg/managed_latency.py --transactions 7200
python3 tests/local_iceberg/managed_latency.py --transactions 7200 --order grouped ordered journaled application
python3 tests/local_iceberg/managed_latency.py --transactions 7200 --single-request
python3 tests/local_iceberg/managed_latency.py --transactions 7200 --single-request --order grouped ordered journaled application
~~~

## Measurement limits

Client timing runs from dispatch until the persistent psql session returns the last response, including Docker transport and the timestamp query after COMMIT. The server timestamps span BEGIN through the first statement after COMMIT. Ordinary mode includes local psql exchanges within that window. Single-request mode sends the same statements in one simple-query request and uses `clock_timestamp()` after COMMIT. The paired residual subtracts each transaction's backend window from its client measurement. The `SELECT 1` controls before and after writes measure an otherwise idle session round trip through the same transport and SQL backend.

A matching observer samples every five seconds in the primary comparison and uses one persistent connection per arm. Backlog is sampled from acknowledged client completions and published source commits. Publication latency is an observed upper bound measured from client completion and includes polling and query time. WAL generation is the difference in cluster insertion positions through drain. Retention is the sampled distance from the pinned slot restart position. WAL I/O timings combine processes of the same backend type, and sampled waits can miss short events. CPU includes workers, database and engine background activity, and in-container observation. Docker transport, host scheduling and per-transaction WAL fsync require independent controls for attribution.

Use `--sample-seconds 0` to measure the effect of the periodic observer, `--maintenance off` to isolate the Iceberg autovacuum setting, and `--synchronous-commit off` to measure the effect of asynchronous application commits in a disposable diagnostic fixture. The durability intervention changes application commit semantics. Keep it separate from the primary comparison.
