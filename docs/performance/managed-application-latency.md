# Managed application latency comparison

All 16 sustained arms passed with 7,200 transactions each at 8/s. Across both protocols and both mode orders, grouped publication raised median client latency by 1.38–1.62 ms versus ordered while using 69.2–75.7% less combined CPU and generating 81.2–81.8% less WAL. The measured latency differences span both the server window and the paired residual. The cause remains unresolved.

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

## Sustained comparison

16 of 16 sustained arms passed, with 368 recorded passing checks. The signed fixture was `973a60ca54d002826056717ff51f9803cb1b47a5` and the installed bundle was built from `1102ca035aecdc3b92f1e7c698b9a5bf36a69b68`. Each arm used a fresh project. Each protocol ran in forward and reverse mode order. [Local evidence](../evidence/2026-12-19-managed-application-latency.json)

| Protocol and order | Mode | Client p50 / p95 / p99 / max (ms) | Backend / residual / dispatch p50 (ms) | Achieved tx/s | Drain (s) | CPU (s) | WAL / retained (MB) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ordinary-forward | application | 4.02 / 4.98 / 6.60 / 29.14 | 2.46 / 1.51 / 4.58 | 8.00 | — | 34.34 | 38.89 / — |
| ordinary-forward | journaled | 1.33 / 3.31 / 5.65 / 117.38 | 0.74 / 0.58 / 6.33 | 8.00 | 27.28 | 824.67 | 762.10 / 46.03 |
| ordinary-forward | ordered | 1.38 / 4.51 / 6.43 / 97.27 | 0.78 / 0.60 / 7.07 | 8.00 | 5.02 | 569.98 | 647.31 / 38.64 |
| ordinary-forward | grouped | 2.97 / 4.88 / 6.58 / 79.02 | 1.73 / 1.21 / 7.19 | 8.00 | 1.30 | 175.56 | 121.95 / 9.00 |
| single-reverse | application | 3.34 / 4.32 / 4.94 / 23.35 | 1.71 / 1.61 / 5.03 | 8.00 | — | 30.39 | 39.20 / — |
| single-reverse | journaled | 1.01 / 2.57 / 4.46 / 117.25 | 0.35 / 0.65 / 6.18 | 8.00 | 17.24 | 856.36 | 756.66 / 38.42 |
| single-reverse | ordered | 1.02 / 3.45 / 4.77 / 82.41 | 0.37 / 0.66 / 6.35 | 8.00 | 2.34 | 564.18 | 651.85 / 62.91 |
| single-reverse | grouped | 2.40 / 4.24 / 5.33 / 42.99 | 1.06 / 1.32 / 6.72 | 8.00 | 1.30 | 170.62 | 122.23 / 8.98 |
| single-forward | application | 3.57 / 4.47 / 5.62 / 23.26 | 1.77 / 1.78 / 6.68 | 8.00 | — | 30.45 | 39.67 / — |
| single-forward | journaled | 1.04 / 2.67 / 4.74 / 102.05 | 0.37 / 0.66 / 4.56 | 8.00 | 48.79 | 910.24 | 768.95 / 68.87 |
| single-forward | ordered | 1.03 / 3.53 / 4.39 / 90.39 | 0.38 / 0.66 / 6.90 | 8.00 | 45.32 | 717.88 | 666.11 / 70.83 |
| single-forward | grouped | 2.60 / 4.36 / 6.04 / 33.25 | 1.13 / 1.40 / 5.03 | 8.00 | 1.51 | 174.44 | 121.32 / 9.13 |
| ordinary-reverse | application | 3.99 / 4.99 / 6.31 / 66.09 | 2.42 / 1.54 / 5.03 | 8.00 | — | 34.39 | 39.83 / — |
| ordinary-reverse | journaled | 1.34 / 3.48 / 5.90 / 97.14 | 0.76 / 0.58 / 5.02 | 8.00 | 43.61 | 908.53 | 771.11 / 65.48 |
| ordinary-reverse | ordered | 1.34 / 4.46 / 5.55 / 73.57 | 0.75 / 0.60 / 7.27 | 8.00 | 2.97 | 592.02 | 646.20 / 49.06 |
| ordinary-reverse | grouped | 2.96 / 4.88 / 6.87 / 51.12 | 1.71 / 1.19 / 6.80 | 8.00 | 0.28 | 176.67 | 121.65 / 9.55 |

### Grouped versus ordered

| Protocol and order | Client p50 / p99 difference (ms) | Backend / residual p50 difference (ms) | CPU difference (s) | Ordered / grouped batches | Ordered / grouped throttled periods (PostgreSQL) |
| --- | ---: | ---: | ---: | ---: | ---: |
| ordinary-forward | +1.59 / +0.15 | +0.95 / +0.61 | -394.41 | 318 / 757 | 10 / 2 |
| single-reverse | +1.38 / +0.56 | +0.69 / +0.66 | -393.55 | 358 / 758 | 59 / 3 |
| single-forward | +1.56 / +1.65 | +0.76 / +0.75 | -543.44 | 274 / 754 | 82 / 1 |
| ordinary-reverse | +1.62 / +1.32 | +0.97 / +0.60 | -415.35 | 307 / 753 | 28 / 2 |

Across 4 complete native pairs, the grouped-minus-ordered client p50 difference ranged from +1.38 to +1.62 ms. The backend and paired-residual columns compare separate medians. Their sum can differ from the client median difference.

Grouped used 69.2–75.7% less combined CPU and generated 81.2–81.8% less WAL. Durable drain was 0.28–1.51 seconds grouped and 2.34–45.32 seconds ordered. Across the native pairs the logs recorded 0 grouped and 58 ordered deadlock retries.

### Latency attribution

Both request protocols and both mode orders reproduced the direction of the client median gap. Changing the protocol removes the local psql exchanges inside the measured server window, so those exchanges and mode order alone cannot explain the observed direction.

The measured median differences place server execution and client transport or scheduling first for follow-up. The backend interval changed by +0.69 to +0.97 ms and the paired residual by +0.60 to +0.75 ms. The backend interval includes waiting and, in ordinary mode, local psql exchanges. The residual includes app, Docker and psql activity outside the server window. The idle round trips include client transport and a small SQL query under lighter load.

Synchronous application commit waiting is a plausible contributor. The short single-request intervention lowered both server medians and changed the client gap from +0.92 to +0.66 ms. WAL I/O records aggregate backend types and do not isolate an individual application commit. Observer, maintenance, quota throttling and deadlocks rank lower as explanations for the recurring median gap because it appeared in short controls without the observer or maintenance and in native arms without observed throttling or retries. Tail stalls may have different causes. Batch sizes and intervals co-vary with the publication strategy and were left at their realized values.

The next comparison should use a persistent direct PostgreSQL client alongside the existing Docker and psql path on the same host. Capture application-backend WAL I/O deltas and repeat both mode orders. This separates transport and client scheduling from the measured server interval while keeping synchronous commit and the publisher unchanged. A separate fixed-cadence run can then test the effect of the different realized publication frequencies.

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

## Host client diagnostic

The optional host client needs Psycopg 3.1 or later with ClientCursor in the fixture's Python environment. It opens one persistent PostgreSQL connection on an ephemeral IPv4 loopback port and sends the same simple-query SQL as Docker psql's single-request mode. Observer and drain queries still use the Docker psql path. The client window includes host scheduling, loopback forwarding and response decoding. The backend window ends at the same post-commit clock sample in both modes.

Run both commands with the same signed archive, images and fixture settings on an exclusive benchmark host. Start with 240 transactions per arm and repeat in reverse mode and transport order before extending to sustained runs. Compare the grouped-minus-ordered difference within each transport.

~~~sh
python3 tests/local_iceberg/managed_latency.py --single-request --transactions 240 --sample-seconds 5
python3 tests/local_iceberg/managed_latency.py --application-transport host-postgres --transactions 240 --sample-seconds 5
~~~

Add `--application-wal-io` to both commands to sample the application backend's own WAL writes and fsync counters. The fixture forces the next statistics flush and samples before and after the timed requests. The counters aggregate a full arm and cannot attribute an individual commit stall.

The host driver passed all four installed 48-transaction smoke arms on signed 829bffc using Psycopg 3.3.10. The mirrored arms accounted for all original commits, matched exact rows and drained in 1.05–2.50 seconds. The first run failed because the driver decoded the WAL sample as a Python object. The corrected query returns JSON text in both transports. These short arms ran during installed fixture checks. Use exclusive matched runs to assess the latency difference. [Local smoke evidence](../evidence/2026-12-20-managed-host-latency-smoke.json)
