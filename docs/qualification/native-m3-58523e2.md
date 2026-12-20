# Managed native M3 integration on 58523e2

The candidate is signed commit 58523e223db67b7d3f21d8074c540177497580a6 with pg_lake 8180647d4535fdb1ed223f92f301ba6094a8ec3e. It targets fresh managed registrations on one PostgreSQL 18.6 primary and database with the local Iceberg catalog. Journaled publication is the default package. Native and grouped publication retain their separate opt-ins.

Both Linux ARM64 archives were built from the clean candidate. The native package includes the matching CDC, bootstrap and supervisor executables. The default package omits the native resource controls and monitoring. The evidence summary records archive and installed payload identities, images and raw result digests. The full artifacts remain local.

## Installed protection

The installed matrix covers the journal upgrade, native lifecycle, ordered and grouped publication, commit-before-feedback recovery, cross-mode ownership and credential isolation, both slot-loss cases and explicit rebuild, CDC pressure, competing admission, abandoned bootstrap reservations, short storage outage, prolonged retry exhaustion and concurrent over-budget transactions.

The aggregate WAL view includes stopped registrations and other cluster slots. Its distances use the oldest viable observed restart position in each scope. Measure physical WAL filesystem headroom independently. Copy reservations account for estimated heap work including TOAST and enforce separate active count, per-copy and aggregate ceilings. The snapshot retains the original exact input limits.

The WAL fixture covers stopped native, same-database journal and physical slots, including a newly created physical slot with unknown retention. The snapshot fixture covers one-copy contention, byte-limit reductions below active use, and capacity recovery after backend termination. Cross-database retention, finite aggregate byte admission across multiple active copies, and sustained application latency under faults remain outside the installed measurements.

The prolonged outage exhausts eight supervisor child retries and durably parks the generation. Storage restoration leaves the receipt and slot feedback untouched until explicit disable and enable. The installed outage run observes the parked state across launcher intervals. Restart coverage in this matrix applies to buffer-limit and slot-loss fences. The two explicit rebuild cases preserve the old mirror and initialize a new slot and mirror from a consistent snapshot before resuming CDC. The operator rehearsal still needs to exercise restart while parked after retry exhaustion and reader cutover and rollback.

## Reader and contention experiments

The cached runtime reproduced the historical split read on statement 277 in the native-only control. The guarded statement-snapshot overlay passed 1,000 targeted reads and the managed 320-transaction smoke with eight concurrent reads and a 0.42-second drain. The managed experiment enables the setting only for the reader session. The one-hour fixture retains the original workload, cap, cadence and 90-second drain deadline.

The separate [class-101 prelock experiment](../performance/wal-direct-prelock.md#sustained-managed-comparison) locks applicable mutation targets in eligible batches. The deterministic ordered fixture passed 16 checks, and both sustained ordered pairs passed. The private wrapper remains disabled by default after mixed drain results and increased PostgreSQL CPU.

## Retained intermediate failures

- The first installed retry-exhaustion fixture started after a deliberate lifecycle child crash had consumed one retry. The terminal fence worked and the fixture's expected increase was one higher than observed. The rerun starts a fresh generation before taking the storage service offline.
- The first managed reader overlay built the native library but could not write its marker because the cached base did not have the marker directory. The guarded overlay creates it.
- The first signed reader smoke with snapshot admission did not bootstrap into an existing empty destination schema. It confused the reserved namespace OID with completed activation. The corrected candidate checks the activation receipt.

## One-hour managed reader qualification

The grouped fixture passed all 35 recorded assertions. It offered 28,800 mixed transactions at eight per second for 3,600 seconds. PostgreSQL had one CPU and 512 MiB. pgduck had one CPU, 2 GiB and a 1536 MB query limit. Swap was disabled. Native maintenance completed 300 observed events. The fixture retained the original 20-second maintenance interval, five-second read cadence and 90-second drain deadline.

| Measure | Observed |
| --- | ---: |
| Consistent concurrent reader statements | 717 |
| Reader median / maximum | 17.69 / 73.27 ms |
| Final durable-feedback drain | 1.07 s |
| Maximum sampled backlog | 58 source transactions |
| Application median / p99 | 2.29 / 6.99 ms |
| PostgreSQL and pgduck combined CPU | 1,351.79 s |
| Deadlock retries / OOM kills | 0 / 0 |

The source and both mirrors matched exactly. The publication receipt, durable replay floor and confirmed slot feedback converged at 0/23923BB8. A duplicate launch after the completed run was interrupted and its private resources were cleaned up before the latency sequence began. The [compact evidence](../evidence/2026-12-20-native-m3-58523e2.json) preserves both run identities, the failed stages and cleanup outcomes.

The gate covers one experimental grouped workload on the guarded ARM64 runtime with the reader-session setting enabled. The [application latency comparison](../performance/managed-application-latency.md) exercises separate application-only, journaled, ordered and grouped cases. Production qualification, aged or wider mirrors, physical filesystem admission, managed streaming and general reader query coverage remain open.
