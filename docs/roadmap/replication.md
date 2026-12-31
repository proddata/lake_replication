# Replication roadmap

The product direction is ordinary PostgreSQL tables continuously mirrored into Iceberg, including a **single PostgreSQL instance mirroring its own data**. The fresh standalone package selects managed native direct publication by default. Journaled publication is explicit for local and remote sources. Direct acknowledges WAL after durable publication.

Start with [supported direction and current boundaries](../design/direct-publication.md). Release execution lives in [release gates](release.md), security work in [the security roadmap](security.md), and proposed conversion/typed-write experiments in [the direct write-path plan](direct-write-path.md). Those proposals are not implemented interfaces.

## First release implementation scope

The 31 December 2026 scope decision fixes four P0 implementation workstreams.
Target a fresh PostgreSQL 18 database on one Aiven primary. The provider
supplies pg_lake, extension binaries and the stock installation. An authorized
`avnadmin` manages ordinary subscriptions through SQL. Use native direct
by default for local Iceberg mirrors and preserve the explicit journaled
path. The [documented limits](../guides/managed-direct.md) apply.
All four implementation workstreams are closed for this scope. The release
candidate and its binaries have yet to be frozen.

| ID | Implementation decision | Exit evidence |
| --- | --- | --- |
| P0-1 | Closed for provider installation | [Ownership and grant review](../qualification/managed-ownership.md) covers the supported owner model, permission checks and the decision to keep customer installation disabled. |
| P0-2 | Closed for extension safeguards | [Admission, pressure, recovery and the retention advisory](../qualification/managed-resources.md) passed locally. Verify cluster retention policy and disk protection during [hosted qualification](release.md#hosted-slot-retention-qualification). |
| P0-3 | Closed for bounded development coverage | [Recovery matrix](../qualification/managed-recovery.md) covers both acknowledgement boundaries, recovery with intact storage and explicit rebuild after history loss. The rebuilt archive passed both journal feedback crash tests. |
| P0-4 | Closed for local integration | [Stock administrator lifecycle](../qualification/managed-ownership.md#evidence-and-remaining-qualification) passed with restricted logins, provider ownership, local credentials and default native publication. Hosted qualification remains a release gate. |

Reopen a workstream for a demonstrated risk of data loss, privilege escalation,
unrecoverable failure, disruption of the application database or failure of
the supported deployment. Track other enhancements in their existing topic
plans. Automatic schema changes, automatic failover, cross-cluster spill
coordination, additional types and architectures, and throughput optimization
are outside this implementation scope. Historical prerelease upgrades remain
optional.

Keep [release qualification](release.md#required-gates) separate. The exact
provider service, candidate correctness and recovery matrix, reader routing,
one-hour trial, endurance, security review and signed artifacts still need
the applicable release evidence. Local rehearsals do not qualify hosted Aiven.

## Implementation and qualification milestones

The [integrated development checks](../qualification/stock-development.md)
cover the stock installer, restricted readers, retention monitoring and
recovery after a failed nullable append with both publication modes active.
Stock readers require bounded, read-only repeatable-read transactions.

The next M4 checks on stock pg_lake should exercise disk exhaustion, WAL
retention and spill limits, then sustained schema contention with concurrent
writes and maintenance. Verify that a restricted administrator can diagnose
and recover failed subscriptions using the documented procedures. Before
M5, freeze a clean source revision and rebuild the archive. The [recovery
results](../qualification/stock-development.md#recovery-and-live-reader-monitoring)
identify the development archive by digest and record a dirty source tree.

Work on M4 in parallel. Run focused checks with each change and batch the
installed and endurance runs at the milestones below. The linked plans own
their checklists. Keep implementation status and qualification evidence in
separate columns when reporting progress.

| Milestone | Scope | Exit evidence |
| --- | --- | --- |
| M4 · integrated features | Runtime verification, filesystem admission, credential scope, retention controls, resumable copy, managed spill and guarded schema evolution | Relevant L0 and L1 results for each change, then the L2 installed smoke on the integrated package |
| M5 · frozen production candidate | Freeze the source, archive, pg_lake profile and deployment settings for the proposed scope | Installed correctness and recovery matrix, security checks, backup and restore, application pool rehearsal and the unchanged ordered one-hour trial |
| M6 · release qualification | [Release gates](release.md) and [native promotion decision](native-direct.md#beyond-the-pilot) | Final native architectures, compatibility, coordinated recovery, approved 24-hour run, signed artifacts and independent verification |

Use **implemented** for code that builds, **tested** for passing focused checks,
**integrated** after a combined package run and **qualified** only for the exact
configuration covered by retained evidence. Record any missing test environment
or failed run with the relevant task. A feature outside the frozen scope stays
disabled or explicitly unsupported.

### Validation levels

| Level | When | Commands and scope |
| --- | --- | --- |
| L0 | During implementation | `make check-fast` generates SQL, checks formatting, runs journaled and direct Rust unit tests, and discovers Python unit tests. Requires a cached Rust toolchain and dependencies, Python 3, Make, C compiler and local loopback sockets. No Docker services. |
| L1 | At a feature boundary | Run the relevant `test-*-fast` targets below plus a small disposable PostgreSQL fixture for database behavior. Use small limits and explicit crash points. |
| L2 | After merging related work | Run `make check` and `make test-integration` with a prepared archive and images. This covers managed lifecycle, journaled coexistence and a 320-commit ordered reader smoke. Run the affected installed fault and restore fixtures separately. |
| L3 | Frozen candidates | Run M5 and M6 qualification separately using the [pilot procedure](../qualification/native-ordered-projection-36a4e99.md#repeat-the-local-gate) and [release gates](release.md). Preserve exact source and runtime identities, failures and journaled regressions. |

For [stock development recovery and reader monitoring](../qualification/stock-development.md#recovery-and-live-reader-monitoring),
run `make -j2 test-installed-stock-recovery test-installed-stock-pool`.
Use the development matrix checker to verify results against one archive.

Use `make test-installed-managed-admin` for the stock administrator workflow
and `make test-installed-commit-crash` for both journal feedback boundaries
in disposable installations. Both use the installed fixture environment.

Use `make test-native-fast` for native workers, admission and runtime profiles,
`make test-snapshot-fast` for activation and dispatch, `make test-streaming-fast`
for spill and cleanup, `make test-security-fast` for log and credential tests,
and `make test-recovery-fast` for retry and schema boundary tests. These are
unit tests. Use `make test-postgres-fast` with a PostgreSQL 18 server installation to run the [direct management fixtures](../../tests/direct_management/README.md)
for live PostgreSQL checks. The [security roadmap](security.md) tracks live
role and grants tests. Review [N10 through N13](native-direct.md#wave-3--qualify-the-integrated-candidate)
for remaining resource and lifecycle work.

The [M4 installed checks](../qualification/m4-development.md) use
`make test-installed-m4` for the current group of changes. Add
`make test-installed-recovery` for a short object-store interruption and
an invalidated slot with an explicit rebuild. Use `make test-installed-restore`
to copy the stopped PostgreSQL and MinIO volumes into a second isolated
project, reject a mismatched object store and test replay after recovery.
Use `make test-installed-iceberg-rebuild` to verify a read-only logical
clone and a separate writable journaled mirror rebuilt from application
data on a fresh install. That fixture checks read-only connections and
prepared statements during a quiet cutover and rollback. Use `make test-installed-schema` for the [opt-in nullable append](../guides/managed-direct.md#add-nullable-columns-in-development),
queued WAL replay and the private stopped cutover rehearsal.
Use `make test-installed-schema-recovery` on disposable projects for backend
crashes, competing migrations, object storage loss and streamed replay. Run `make test-installed-streaming` to check
interleaved commits and replay after an injected exit under private grants.
Use `make test-installed-stream-configured` for administrator opt-in,
provisioning, crash replay and dropped-subscription cleanup on the
PostgreSQL data filesystem. Use `make test-installed-stream-crash` for separate capture-child and
supervisor termination tests. Run `make test-installed-stream-drop` for
rollback, locked claims and automatic cleanup after removal. Use
`make test-installed-stream-pressure`
for fixed-extent refusal and replay. Run `make test-installed-stream-shared`
for two supervised subscriptions competing for a common spill quota.
Use `make test-installed-stream-growth` to exercise incremental reservation
growth and automatic replay under that quota. Run
`make test-installed-stream-disk` to exhaust bytes and inodes with a
competing process on a dedicated 8 MiB tmpfs during active capture.
Use `make test-streaming-disk-race` for the Linux library test that consumes
the remaining space between measurement and write on a private Docker tmpfs.
These targets create disposable installations. The separate `make test-installed-reader` target runs 320
ordered transactions with a statement snapshot reader on the development
projection runtime. It checks the archive checksum and revision marker.
Use the clean candidate procedure for qualification.

### Earlier performance work

- [x] Attribute native publishing-backend CPU on the coordinated runtime with three rotated baseline/disabled/enabled comparisons. The [profile](../performance/wal-direct-native-stages.md) identifies catalog loading as the largest measured CPU stage; measured PostgreSQL CSV callbacks and typed JSON reconstruction are small in this workload. Engine-side parsing/encoding/upload separation and wider/bulk shapes remain open.

- [x] Prototype selective mutation statistics on the coordinated runtime, retaining the original file locks and unchanged control. Three short pairs show 6.21% lower median CPU before compaction and small, variable differences afterward; see the [experiment](../performance/wal-direct-selective-stats.md).
- [x] Repeat the same 15-minute 6/8-transactions-per-second maintenance fixtures. Selective v16 passes both, including the previously failing 8/second case with exact rows and a 3.40-second drain. Total 6/second CPU is 1.75% higher than the historical v14 baseline; preserve that tradeoff and the earlier failed envelope.
- [x] Repeat the selective-statistics 8/second comparison in three fresh same-image off/on pairs. All enabled cases pass with exact rows; all disabled controls miss the drain deadline. See [repetitions and reader qualification](../performance/wal-direct-selective-repeat.md).
- [x] Run the concurrent-reader soak and isolate its failure. A native READ COMMITTED split read reproduces on the coordinated baseline without a WAL publisher or selective statistics. A guarded statement-snapshot repair passes targeted reads plus 320 journal/direct/crash regression checks.
- [x] Complete the corrected one-hour reader run: 723 consistent reads and no OOM/retry, but the 8/second envelope still fails its drain deadline, with 27,483/28,800 published in the last observation. Preserve the failure and missing final row verification; see [reader qualification](../performance/wal-direct-selective-repeat.md).
- [x] Run the no-reader and increased engine-memory controls. Both missed the deadline. At 3 GiB the engine recorded no memory-limit events and publication reached 27,993/28,800. See the [investigation record](direct-write-path.md#efficient-investigation-of-late-run-slowdown).

The [native direct delivery plan](native-direct.md) owns the remaining direct implementation and qualification tasks. Managed native direct is the fresh-install default for the standalone topology. Journaled publication is explicit. External writing is deferred.

The existing source-push change-log transport is an optional separate experiment, not a prerequisite for local direct publication. Its detailed work and unfinished experiment-specific tasks are retained in the [historical source-push checklist](../archive/source-push-implementation-checklist.md).

## Implementation and qualification record

- [x] Qualify consistent initial copy, streamed mutations and rollback in one database.
- [x] Qualify local stop/start, shared-instance restart, nullable-column schema evolution and cleanup.
- [x] Verify explicit application-table selection prevents replication feedback.
- [x] Measure bounded single-instance CPU/memory, WAL, observed object operations and publication-latency upper bounds with fresh application-only baselines. In the 120-transaction local experiment, opt-in 1-second coalescing reduces CPU from 19.72 to 9.33 seconds and observed S3 requests from 1,442 to 942; sustained sizing remains open.
- [x] Qualify managed initial-copy interruption with concurrent writes, local streaming disconnect and replay, mirror-reader isolation, blocked publication and object-store outage in bounded fixtures. Earlier real publication backend-crash boundaries pass 27 checks; current-core runtime probes add managed recovery and contention evidence.
- [x] Add opt-in publication coalescing with bounded delay, responsive stop/restart and early flushing under journal transaction/byte pressure.
- [x] Qualify native local mirror compaction and bounded, checkpoint-safe journal cleanup followed by continued replication. Final-runtime publication crash tests (27 checks) and default logical compatibility cases (54 checks) pass.
- [x] Extend the local comparison to 1,000 paced transactions per mode with control-plane publication observation; mirrors match and application p99 remains around 8 ms in that bounded run.
- [x] Correct JSONB WAL publication and qualify supported scalar/compound-key/TOAST values under primary-key and full-row identity.
- [x] Qualify one controlled flow under explicit CPU/RAM caps (PostgreSQL 512 MiB, engine 1 GiB), with journal admission restricted to one transaction. Smaller internal query-budget attempts fail and are retained as unsupported configurations.
- [x] Map bounded transaction-shape trade-offs and add opt-in independent INSERT grouping with native target/DDL/permission fences. Guard tests (18 checks), grouped publication crash recovery (29 checks) and default logical compatibility (54 checks) pass on the final runtime; timed comparisons are recorded separately.
- [x] Qualify a bounded local WAL-retention overrun: lost history reports a critical source error without advancing checkpoints or replacing its invalidated slot; application commits continue and an explicit fresh snapshot restores streaming while preserving the previous mirror (17 checks). Deployment-specific disk and power-loss qualification remains open.
- [x] Extend grouped local mirroring to 10,000 transactions at an offered 100 transactions/second: exact 40,000 rows per table and bounded-run recovery after a 4.61-second drain. This does not establish a production capacity maximum.
- [x] Qualify actual WAL ENOSPC on a private 128-MiB filesystem: shared PostgreSQL stops, committed heaps survive, and freeing space/restarting restores exact mirroring and continued writes (12 checks).
- [x] Qualify bounded full-PGDATA ENOSPC: a failed application table extension aborts without changing committed heaps; freeing space restores exact mirroring and continued writes (12 checks).
- [x] Compare same-instance mirroring against remote logical pull with identical runtime/batching/storage, INSERT and mixed workloads, fresh volumes and reversed-order repetitions (eight fixtures, 56 checks). Total CPU is similar in these bounded runs; remote pull moves most replication CPU/memory/WAL away from the application side. See [comparison](../performance/local-pull-comparison.md).
- [x] Profile publication phases and add ordered typed DELETE key filtering. Reversed-order local comparisons show 21% lower median CPU on small mirrors and 35% with 20,000 existing rows/table; 189 packaged qualification checks and `make check` pass. See [optimization report](../performance/local-delete-filter.md).
- [x] Enforce opt-in coalescing between live-stream publications, preserve pressure and receiver-exit draining, and expose flush reasons. Counterbalanced mixed workloads use about 31% less CPU and 16% fewer mirror requests, with a higher sampled publication-delay upper bound. See [window report](../performance/local-coalescing-windows.md).
- [x] Profile UPDATE costs and add guarded convert-once handling for wide multi-row runs. Counterbalanced 48-column/32-row pipeline trials show about 10% lower median CPU; narrow paths are retained. Exact types, unchanged TOAST, schema evolution, fallback and wide crash recovery pass. See [UPDATE report](../performance/local-update-conversion.md).
- [x] Extend direct maintenance load tests to 15-minute write phases at 6 and 8 transactions/second. The 6/second run passes 25 checks with exact rows, 11 recovered deadlocks and an 11.83-second drain, but sampled p95 lag reaches 43.52 seconds. At 8/second, the last sample publishes 5,959/7,200 and the drain deadline fails despite 45 recovered deadlocks. Both reach the PostgreSQL memory boundary without OOM. See [sustained maintenance report](../performance/wal-direct-sustained-maintenance.md).
- [x] Test acquiring native target locks before direct publication writes. The opt-in child image passes 398 native checks, reduces observed 6/second CPU from 677.66 to 589.03 seconds and sampled p95 lag from 43.52 to 6.15 seconds, with zero retries. The full 8/second run still fails its drain deadline despite zero retries; release defaults remain unchanged. See [native lock experiment](../performance/wal-direct-prelock.md).

### Direct-publication qualification record

- [x] Add an opt-in, manually bootstrapped frozen-schema direct publisher, with bounded committed transactions, final-table/checkpoint atomic commit and WAL acknowledgement afterward. Ordinary and real publication-crash fixtures pass 125 checks without bulk PostgreSQL journal rows. See the [experiment](../../experiments/wal_direct/README.md).
- [x] Compare direct publication with a matched per-commit journal control and a coalesced journal reference: 12 fresh fixtures, reversed order, INSERT and mixed workloads, 82 checks. Direct reduces WAL by about 29%/11% versus the matched control, with only small descriptive CPU differences; coalesced journal remains much cheaper. See the [performance report](../performance/wal-direct-performance.md).
- [x] Add bounded direct coalescing with count/row/byte/time limits, idle flushing, fresh windows, stop/replay and grouped crash qualification (180 native checks). Matched-policy comparison passes eight fixtures/60 checks, with about 12%/11% lower CPU and 43%/11% lower generated WAL for INSERT/mixed workloads; direct makes slightly more publications/requests and retains more mixed-workload WAL. See [follow-up](../performance/wal-direct-coalescing.md).
- [x] Add bounded nonempty direct snapshot alignment without PostgreSQL row-data staging. Exported-snapshot copy, pre-export DDL fencing, concurrent changes, interrupted retry, lost response, existing-target/type guards and three real snapshot publication crashes pass 138 checks; immediate/coalesced streaming adds 104 passing regression checks. See [snapshot report](../qualification/wal-direct-snapshot.md).
- [x] Add opt-in streamed transactions with quota-controlled disposable spill, subtransaction abort, bounded atomic apply chunks and a durable replay floor for interleaved commits. Large transaction, quota, real spill ENOSPC, corruption, replay and three real publication-crash fixtures pass 79 checks; ordinary/coalesced/snapshot regressions add 134 checks. See [streamed recovery](../qualification/wal-direct-streaming.md).
- [x] Qualify direct storage outage and actual checkpoint-enforced WAL-history loss in both modes: application commits continue, unpublished WAL stays unacknowledged, exact replay recovers storage outages, and explicit fresh snapshots restore lost history while preserving old mirrors (54 checks). Production retention sizing and automatic supervision/rebuild remain open.
- [x] Measure bounded direct/journal resource limits, correct application-XID/empty-bookkeeping accounting, and add worker lifetime RSS/CPU diagnostics. Final no-swap memory trials pass five fixtures/94 checks; the 20,000-row-per-table journal fixture OOM-kills PostgreSQL at 512 MiB while direct completes. Mixed engine-budget failures and five-minute overload trials remain failed configurations; production sizing is still open. See [sizing study](../performance/wal-direct-sizing.md).
- [x] Profile publication growth with fixed batches, native query/decode counters and compaction. Repeated full file-catalog loads for UPDATE/DELETE dominate the growing cost; compaction cuts observed batch apply from 4.300 to 2.411 seconds while preserving rows/checkpoint. A tested unused-stats candidate has no useful gain. See [profile](../performance/wal-direct-publication-profile.md).
- [x] Add bounded whole-publication deadlock recovery and repeat sustained load with maintenance. The v13 qualification passes 345 native checks, including exact replay of 1,000 transactions at 4/second, one recovered deadlock and a 1.18-second final drain. The 3,000-transaction run at 10/second still fails its drain deadline despite recovering 15 deadlocks; production capacity remains open; the later prelock experiment above addresses the measured lock cycle in bounded fixtures. See [recovery report](../qualification/wal-direct-deadlock-recovery.md).

Large resumable snapshots and production qualification remain in the [native direct delivery plan](native-direct.md). Bounded streamed spill and outage/history-loss recovery are already implemented and tested above.
