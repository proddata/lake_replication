# Deliver managed native direct publication

The first release targets one PostgreSQL 18 primary and database, with pg_lake
as sole mirror writer and the local PostgreSQL catalog as commit authority.
Managed native direct is the fresh-install default. Journaled publication is an
explicit choice. Grouped publication requires explicit selection. The pilot and
production release each require their own evidence.

This is the owning checklist for direct delivery in the [replication roadmap](replication.md). Read the [publication contracts](../design/direct-publication.md) and [prototype instructions](../../experiments/wal_direct/README.md) first. Work starts from the prototype at `2051e5d`. Existing bounded snapshot, spill, replay, retry and crash fixtures are regression baselines.

## Current M4 integration

The [installed development checks](../qualification/m4-development.md) cover
N10 filesystem admission, N12 lifecycle and monitoring, and a private N13
handoff. Fresh installations select bounded bootstrap. The managed keeper
and attachment fences now cover per-table private stages, shared input
limits, page receipts, replacement, independent verification and cleanup.
The verifier can resume at a committed page. Private activation materializes
all verified heaps into local Iceberg targets in one transaction, with
250,000 rows and 128 MiB of encoded input across the attempt. Ordinary bootstrap retains its 100,000-row and 64 MiB limits. The installed worker replayed three retained commits
and a new transaction from that activation. The private controller can verify the committed
activation after losing its response. The installed fixture replaces a dead
copier and resumes verification at the next receipt. The supervisor waits for a live keeper,
reconciles cleanup and verifies an existing activation before dispatching CDC.
When the export is lost before activation, the supervisor can discard
the original private stages after both keeper backends exit and start a
fresh bounded copy on the retained slot. A missing activation receipt for
an activated keeper remains an error. With the fixture's private selector
and scoped grants, the installed initializer created the keeper, replaced a
terminated copier at the committed page boundary, verified the original
rows and activated the mirror. The supervisor then dispatched CDC on the
retained slot in the same generation. A separate process kill after page
one forced a fresh export and full recopy without advancing feedback during
restart. [Initializer recovery](../qualification/m4-development.md#initializer-and-verification-recovery)
covers the observed boundaries. Public selection and broader recovery
testing remain open. [Installed worker handoff probe](../../tests/local_iceberg/managed_snapshot_handoff.py)

The [nullable append check](../guides/managed-direct.md)
is read-only with respect to both schemas. A separate owner-only function
checks for queued output before a transactional nullable text append.
The transaction store supports reserved spill, exclusive ownership per
generation, verified replay and reclamation. A scoped worker connection can
authenticate the current generation. Administrators can resolve obsolete
identities after subscription removal. The launcher reclaims bound obsolete
generations after a committed drop. It preserves the latest identity and
any generations without a trusted binding. A shared trusted registry binds one coordinator root per
filesystem. Workers sharing that root enforce common spill limits while
generations or claims remain. The [private installed streaming fixture](../../tests/local_iceberg/managed_native_streaming.py)
exercised live pgoutput, scoped ordered publication and replay on Iceberg.
A smaller commit published while an earlier transaction pinned feedback.
After a handled exit between publication and feedback, a replacement
reconstructed the open transaction and skipped the durable commit.
An [administrator command](../guides/native-pressure.md#configure-managed-streaming) enables supervised streaming after bootstrap.
The launcher replaces failed processes and a successor reclaims obsolete
claims before replay. A [fixed-extent refusal](../../tests/local_iceberg/managed_stream_pressure.py)
preserved the receipt and feedback. The [shared quota check](../../tests/local_iceberg/managed_stream_shared.py)
verified that two supervised subscriptions see the same charge and recover
automatically after contention. Filtered transactions claim space at their
first relevant change. The [packaged monitor](../guides/native-pressure.md#development-spill-diagnostics)
reports generation-bound samples and warns when another initial step cannot fit.
Fresh installations use non-streamed capture. N10 tracks the four managed
streaming priorities and the remaining sustained pressure qualification. [Spill design](../design/native-streaming-spill.md) · [Capture tests](../../worker/src/direct_stream.rs)

## Patroni deployment scope

Use the [Patroni failover agent brief](patroni.md) for N5 recovery, N9 ownership and N10 retention work that affects multi-node deployment. Require its failover and shared-storage evidence before including Patroni in the N14 support decision. The standalone pilot can proceed independently. Patroni support remains unqualified.

Keep slot provisioning behind the controller so standalone slot creation and future failover slot provisioning can share the same exported-snapshot contract. Store the accepted source timeline with durable progress. A timeline change remains a hard stop pending HA3 continuity proof and HA5 rebinding. Keep worker login and generation checks in PostgreSQL, with a separate admission point for external leadership checks before bootstrap or publication. A local primary check cannot establish that an old primary has lost access to the warehouse.

## Start four agents

Give each agent the brief below and its task ID. Start all four from the same reviewed commit containing this plan. Use one worktree and branch per task. The integrator owns this checklist, cross-task wiring, migration numbering, shared manifests, CI, packaging and index updates. Agents return their evidence for integration. Coordinate any file outside the assigned scope before editing it.

| Agent | First assignment | Next assignment after dependencies land |
|---|---|---|
| A · publication | N1, extract and test the direct writer boundary | N5, then N8 |
| B · performance | N2, measure early and late catalog work | N6, then N11 |
| C · correctness | N3, build an independent recovery test matrix | N7, then N10 |
| D · lifecycle | N4, design subscription ownership and migration | N9, then N12 |

Copy this brief with the selected ID into each agent session.

> Implement only the assigned task in docs/roadmap/native-direct.md. Read AGENTS.md, the task dependencies and linked contracts first. Keep explicit journaled publication and the frozen prototype controls working. Use the assigned files and a private fixture. Return the commit, changed paths, commands, pass and failure evidence, remaining risks and the contract needed by the next task. Report a missing prerequisite explicitly. Leave checklist and release decisions to the integrator.

Use separate Compose projects, slots, buckets, ports and output directories. Check harness defaults before starting. Give B exclusive use of the benchmark host during timed runs. Queue other native integration runs on that host or use a different host. Do not change the frozen comparison harness or its dependencies during N2. A and D can work against copies while B measures the baseline.

## Boundary to preserve

| Responsibility | First implementation | Constraint for a later writer |
|---|---|---|
| Source and batching | Decode ordered source transactions, keep schema identity, old keys, unchanged TOAST markers, commit/end LSNs and stream identity. Preserve transaction boundaries through coalescing and bounded spill. | No target SQL, catalog handles or object-store credentials in the shared batch contract. Allow bounded chunk iteration for large transactions. |
| Writer | Validate mappings, apply ordered changes, and commit all affected native tables and publication progress in one transaction. | A writer owns encoding, target validation, commit and durable outcome lookup. A remote commit cannot inherit PostgreSQL atomicity by implementing the same interface. |
| Progress and recovery | Distinguish committed, definitely aborted and unknown outcomes. Check stream identity and expected prior progress. Resolve unknown outcomes from durable state before replay or feedback. | The receiver alone sends feedback. Never derive it from a successful upload, a timeout, a spill file or the highest observed commit alone. |
| Ownership | Bind source, slot, subscription, generation and target ownership. Reject overlapping targets and changes of writer on an active stream. | One writer per table. Reserve a separate writer identity in the design. No plugin system, public external mode, Arrow dependency or REST implementation in this phase. |

For direct streaming, acknowledged progress must never exceed the durable replay floor, which can trail published progress while an earlier transaction remains open. For ordinary direct publication the final durable commit bounds feedback. Journal feedback continues to depend on durable staging. Do not route journal admission through the direct writer.

## Wave 1 · independent work

[Local integration results](../qualification/native-direct-wave1.md) cover N1 (`225084e`), N3 (`cc0889b` and `8b60b10`) and the N4 model (`38a0946`). N5 has a partial durability fix in `f875357`. N2 completed the [paired diagnosis](../performance/wal-direct-late-catalog.md#instrumented-one-hour-result-and-n2-decision) on 8b60b10 and e5bbadb using the controls from d2f50c2. The instrumented run missed drain. Capacity remains unqualified.

- [x] **N1 · Extract the smallest useful writer boundary.** No dependencies. A owns `worker/src/direct.rs`, `direct_stream.rs`, `direct_retry.rs` and new private direct modules. Trace ordinary flush and streamed apply first. Move native SQL, commit and reconciliation behind a private Rust interface used by both paths. Preserve wire messages, SQL contracts, retry classification, spill limits and existing feature flags. Keep the current representation behind an adapter where necessary. Demonstrate a test double that consumes ordered changes without PostgreSQL, returns an unknown result and later resolves it. Test commit, abort, stale progress, lost reply, interleaved spill and zero feedback on ambiguity. No second production writer or extra full-batch copy. Deliver the interface and call sequence to C and D.

- [x] **N2 · Diagnose sustained slowdown.** No dependencies. B owns the [stage profiler](../../experiments/wal_direct/stage_profile/README.md), `tests/local_iceberg/wal_direct_late_job.py`, `tools/analyze_late_publication.py` and a performance report. Follow the [existing investigation](direct-write-path.md#efficient-investigation-of-late-run-slowdown). Locate and verify the recorded 3 GiB baseline and v17 parent image first. If unavailable, record that gap and regenerate a matched control with fresh provenance. Run smoke then full offered load with `--profile-image`, `--engine-memory-mib 3072` and readers off. Compare minutes 10 and 50 for catalog CPU and entries per published transaction, vacuum time, waits, backlog and throughput. Distinguish loader output from entries examined. Return a ranked explanation and one controlled intervention or a discriminating probe if inconclusive. A failed drain can complete diagnosis only.

- [x] **N3 · Characterize recovery independently.** No dependencies. C owns new `tests/local_iceberg/direct_contract_*.py` fixtures only. Run against the unchanged prototype, then replay against N1. Exercise pre-commit crash, commit with lost reply, restart before feedback, nested savepoint rollback, interleaved streamed commits, multi-table key changes, TRUNCATE and interrupted spill. Record actual slot feedback, replay and publication progress and independent source/mirror comparisons after recovery. Include a role with asynchronous commit defaults. Deliver deterministic regression cases and explicitly identify any failing invariants for N5. Avoid changing B's measurement inputs.

- [x] **N4 · Specify managed ownership.** No dependencies. D owns a proposed design section in [publication contracts](../design/direct-publication.md) and isolated SQL fixtures under `tests/direct_management/`. Map the singleton stream and relation keys in [install.sql](../../experiments/wal_direct/install.sql) to durable subscription-scoped state. Define configuration defaults, allowed transitions, ownership checks, worker privileges, table exclusivity, cleanup and upgrade from current journal-only installs. Show two independent subscriptions, conflicting target rejection, stale generation rejection and unchanged existing subscriptions in the fixture. Specify how ordinary and streamed replay positions survive restart. Get interface review from A before N9. No shipped migration or public syntax in N4.

### Current integration sequence

The [combined candidate and stopped-stream drop](../qualification/native-direct-followup.md#combined-candidate-and-stopped-stream-drop) qualify the private ordinary planner and controller fixtures. Keep N5, N6 and N9 open. Complete durable sink recovery and scoped bootstrap (N5 and N8) before attaching native workers to the packaged launcher (N9). Add pressure and progress reporting (N10) before freezing a candidate for the matched batching trials (N11). Move the packaged pilot through N12 and the release and security gates before expanding support.

## Wave 2 · safety, performance and integration

[Wave 2 local results](../qualification/native-direct-wave2.md) cover bootstrap durability under two role defaults, the N7 reader matrix, a focused N8 retry guard and the experimental transaction cap. These tasks remain open for the broader coverage below.

- [ ] **N5 · Enforce durable outcomes** (A, N1 + N3). Own direct writer and stream progress. Validate effective durability settings for direct copy, apply and replay-floor updates, including unsafe role defaults. Use durable state to handle unknown commits and fence stale publishers. Prove N3 passes without duplicate effects or feedback beyond the safe floor. Escalate any journal-specific failures to the [release owner](release.md) with a reproducer and require a separate fix before promotion.

  [Ordinary WAL sender reconnect](../qualification/native-direct-followup.md#wal-sender-reconnect) passed buffered and durable publication loss cases. The [ordinary sink reconnect fixture](../qualification/native-direct-followup.md#automatic-ordinary-sink-reconnect) also recovered from a lost successful COMMIT reply in the same process. The [streamed reconnect fixture](../qualification/native-direct-followup.md#streamed-publication-reconnect) covered an ambiguous streamed COMMIT and retained the pinned replay floor. Managed fencing and extended server and storage outages remain open.

[Short file-count experiment](../performance/wal-direct-late-catalog.md#n6-controlled-file-count-experiment) completed in reversed order. Compaction reduced replay catalog CPU but cost more than the time saved over 64 transactions. The [192-transaction extension](../performance/wal-direct-late-catalog.md#extending-the-compaction-comparison-to-192-transactions) also missed break-even. Keep N6 open for an offered-load comparison with maintenance, reader checks, application p99 and WAL measurements. No automatic maintenance change was adopted.

- [ ] **N6 · Test one performance change** (B, N2). Own an isolated experiment under `experiments/wal_direct/` and matched benchmark fixtures. Compare unchanged and candidate builds in reversed order on identical aged workloads. Keep maintenance, hardware, reader workload and deadlines fixed. Report application p99, CPU, published rows/s, lag, retained and generated WAL, memory, file counts, request counts and recovery. Preserve negative findings. Adopt only a measured improvement that passes correctness controls. If it fails, record the decision and next experiment. No automatic promotion of diagnostic patches.

  One [15-minute paired trial](../performance/wal-direct-grouped.md#sustained-paired-trial) completed with both arms at 7,200 commits. Preserve the earlier replication timeout after host sleep. Repeat with automatic maintenance, wider key distributions and resource accounting before qualification.

  The [short WAL comparison](../qualification/native-direct-followup.md#ordinary-wal-comparison) reduced final files from 514 to 30 over four windows. Two [reversed pairs on seeded mirrors](../performance/wal-direct-grouped.md) with a concurrent reader and scheduled VACUUM ended at 390 versus 26 files. The fold including validation grew from 5.69 to 59.18 ms. The [million-row comparison](../performance/wal-direct-grouped.md#range-validation-on-million-row-mirrors) measured smaller join inputs on both layouts. [Ordered fallback](../performance/wal-direct-grouped.md#automatic-ordered-fallback) remains limited to specific windows in a separate overlay. See the [asynchronous publication investigation](async-publication.md) for the five-minute freshness experiment shared with N11.

- [ ] **N7 · Qualify native reader visibility** (C, N3). Own `wal_direct_reader_snapshot.py` and `experiments/wal_direct/read_snapshot/`. Preserve the known split-read reproducer and a heap control. Test joins, subqueries, prepared statements, concurrent maintenance and schema changes on the candidate. Require consistent committed epochs within each statement, exact final rows and journal crash regressions. Report any required native patch separately. Exact packaged verification remains with [G3](release.md).

- [ ] **N8 · Guard bootstrap and schema changes** (A, N4 + N5). Own direct initialization and descriptor checks. Use N4's subscription keys. Enforce the bounded snapshot and frozen-schema limits for the pilot. Test concurrent writes, incompatible source and target DDL, changed type or identity, interrupted bootstrap and lost commit response. Reject unsupported cases before acknowledgement and prove a fresh snapshot restores exact rows while preserving the previous mirror.

  The [scoped snapshot fixture](../qualification/native-direct-followup.md#scoped-snapshot-cutover) verified committed retry and handoff to ordinary CDC in a private namespace. Trusted initialization remains in place while managed claims and generation fencing are open.

The [N9 concurrency model](../qualification/native-direct-followup.md#stop-takeover-and-permissions) now exercises a blocked stop and generation takeover. The [native lifecycle and sink tests](../qualification/native-direct-followup.md#native-lifecycle-and-sink-termination) extend this to a real slot and Iceberg effects for one trusted prototype stream. The [split-login fixture](../qualification/native-direct-followup.md#split-login-and-lost-commit-reply) binds publication to a dedicated login for each generation. The [two-stream fixture](../qualification/native-direct-followup.md#two-scoped-native-streams) exercises scope isolation and controller-driven sender reaping. Packaged launcher integration and automatic sink-failure restart remain open.

- [ ] **N9 · Implement managed subscription lifecycle** (D, N4 + N8). Integrator allocates migrations and extension edits. D owns the supervisor, launcher integration and direct management fixtures. Replace singleton assumptions, wire explicit opt-in, generation fencing inside each publishing transaction, credential rotation, stop, restart, drop, status and upgrade. Coordinate direct call sites with A before merge. Test two subscriptions, stale worker takeover, blocked publication during stop, denied access, slot loss and restart with a non-superuser login. Reject unsupported catalog and mode changes. Follow the [security roadmap](security.md) for trust boundaries.

The [repeated-disconnect and fenced grouped fixtures](../qualification/native-direct-followup.md#repeated-disconnects-and-fenced-grouped-publication) passed with the experimental worker and controller. N5 and N9 remain open for packaged generation fencing and automatic storage recovery.

### N9 · M1 installed managed native lifecycle

M1 covers PostgreSQL 18, one primary and database, native pg_lake with a local PostgreSQL catalog, and explicit native opt-in. Use the existing bounded snapshot, supported table and mutation shapes, ordered native writer, authenticated generation fencing, durable feedback and replay rules, and basic status and restart. Journaled remains the default. Grouped integration follows in M2. Patroni takeover, external writers, Polaris, pgBackRest, five-minute windows, resumable large copies, general schema evolution, advanced optimization and monitoring, dynamic credential rotation and extended production qualification stay in their existing roadmap sections.

**M1 passed for the local experimental scope on signed a4fc1d5.** The [qualification report](../qualification/native-m1-a4fc1d5.md) records the installed acceptance matrix and all nine regression targets, including the original lost-reply assertion failure and the corrected test rerun on unchanged binaries. M2 grouped integration can begin. Broader N9 work, including credential rotation and multi-subscription qualification, remains open.

| Task | M1 status | Installed evidence |
| --- | --- | --- |
| N9.1 | Passed | Default archive and beta.4 ownership upgrade, including ambiguous-owner refusal. |
| N9.2 | Passed | Native target retained through stop and resume, conflicting journal claim rejected and identities released on DROP. |
| N9.3 | Passed | CREATE provisioned the slot and isolated source credentials. |
| N9.4 | Passed | Supervisor dispatched the opt-in worker alongside an active journal subscription. |
| N9.5 | Passed | Automatic snapshot reached exact rows and transitioned to CDC. |
| N9.6 | Passed | Ordered mutations converged and sampled feedback matched the durable replay floor. |
| N9.7 | Passed | Stop preserved rows, resume caught up and stale publication failed in both states. |
| N9.8 | Passed | Worker restart recovered. Missing and invalidated slots stayed blocked across PostgreSQL restart. |
| N9.9 | Passed | DROP removed owned state and preserved published mirrors. |
| N9.10 | Passed | Installed lifecycle, slot-loss, safety and default upgrade fixtures passed. |

#### Earlier M1 runs

The first installed M1 run built and installed the native bundle, started the default journal subscription, created the populated source and publication, and registered native mode through CREATE SUBSCRIPTION. Automatic snapshot was the first failing acceptance step. The supervisor's source credential query failed with permission denied for schema lake_replication. The native control plane needs subscription-scoped credential and service admission, packaged worker preparation, and fenced publication before snapshot-to-CDC can be verified. The fixture retains the run under project `lake-push-probe-20261219-171532-2f314ea5`.

Installed acceptance passed through automatic snapshot, CDC, exact mutations, stop, resume, worker restart, durable WAL feedback, drop and continued journal publication in project lake-push-probe-20261219-191734-ca528d84. The previous run reached durable WAL feedback and failed scoped schema cleanup. The passing bundle binds each control schema by OID and removes it on native registration deletion. M1 qualification still requires the safety and packaging regressions.

Signed revision 07ca0f5 passed installed opt-in lifecycle in project lake-push-probe-20261219-194319-d70959c3 and default installation, journal ownership upgrade and exact journal row checks in lake-push-probe-20261219-193914-d91d9922. The installed safety run lake-push-probe-20261219-194344-5fe11fc0 rejected stale publication after stop and resume, cross-subscription credential access and a journal claim on the native target. Removing the inactive slot made preparation reject startup as requiring resynchronization. The supervisor exits before recording that permanent failure, so the launcher repeatedly starts it. M1 remains open for durable failure reporting, bounded relaunch, and the final slot safety assertions.

The working tree based on `07ca0f5571a5fb89e7c40b9effb56da1a7318c36` passed the [installed slot-loss fixture](../../tests/local_iceberg/managed_native_slot_loss.py) for a missing slot (`lake-push-probe-20261219-201729-bcbdcc3e`) and PostgreSQL 18 idle-timeout invalidation (`lake-push-probe-20261219-201800-12aae631`). Admission committed `resync_required` and service error together. Both runs verified critical health, no scheduled retry or relaunch across polling and PostgreSQL restart, unchanged progress and mirror rows, refused resume, successful DROP and continued journal publication. A blocked reservation requires explicit rebuild.

The same native archive passed the ordinary installed lifecycle (`lake-push-probe-20261219-201835-2dc5ea55`). The default archive passed installation, journal ownership upgrade and exact rows (`lake-push-probe-20261219-201755-7e396d3a`). Local evidence under `.qualification/<project>/` includes source snapshots and image identities for pg_lake `8180647d4535fdb1ed223f92f301ba6094a8ec3e`. Native archive SHA-256 was `5b8bf8eaa9b82ea2d329d9efd7f1244b314d6284c66c4683795f50e61a6d1fb3` and default archive SHA-256 was `76b384b875fe7185e3a1000f9ed5138c0e3c829d7afd8b0f35ebb918eb6c1153`. M1 remains open for signed candidate verification.
### M2 · Managed grouped publication

The smallest viable change is inside the scoped SQL writer. Keep the current receiver, PendingBatch, Native::commit, Writer trait and fenced public publish signature. The worker already submits original mutations, transaction count, previous position, last commit and end positions. The scoped installer renders an ordered template and the fenced wrapper calls publish_internal. Place the fold and eligibility helpers beside the maintained writer template and call them inside publish_internal. Keep the experimental overlays as evidence. Avoid deploying their superuser checks, experimental settings or replacement progress functions.

Use a controller-authorized per-subscription strategy with ordered as the default. Read it inside the fenced transaction after authenticated admission and under the same lifecycle lock. Avoid a worker-controlled GUC as the authority for opting in. Keep the same bounds of 32 source commits, 4,096 source changes and 8 MiB. Enable bounded coalescing in the paired acceptance arms with identical settings where grouping across commits needs coverage. Leave managed streaming eligibility unchanged.

Use one transaction and one receipt algorithm shared by both strategies. Preserve the original flat JSON payload and count and bind the receipt to previous, commit and end LSNs. A changed strategy must not change retry identity. Exact retry checks must precede applicability and starting-state checks. M2 qualification covers native subscriptions created with the M2 bundle. In-place upgrades of prerelease M1 native subscriptions are outside M2 scope. Keep effects, original count, publication count and replay floor updates in the same transaction. A flat batch does not retain intermediate boundaries, so keep the original supported current-state contract and avoid claiming transaction-history identity.

Factor descriptor/mapping and native lock validation so it runs before the fold reads the target. Keep all required native locks, ownership and descriptor checks. Port the bigint range and exact starting multiplicity logic from candidate_validation.sql, including canceled keys. Retain full-row and qualified key eligibility. The first grouped candidate can stay limited to confirmed complete rows and fixed keys. Any ordered fallback should be a classified pre-DML branch that reuses the qualified original path. Never catch an apply failure and rerun in order. Keep unsupported shapes fail-closed until specifically qualified. No Rust mutation transformation or extra journal writes are needed.

Use managed_native.py as the installed product entry point for a differential pair. Run ordered and grouped from identical starting state and deterministic per-window inputs, with enough outstanding commits to exercise batching. Assert exact multiset equality, original source counts, durable checkpoint/floor and bounded feedback. Verify grouped selection and a cancellation path with a lightweight per-publication assertion so the pair cannot pass by using ordered twice. Reuse test_consolidation.py randomized chains and port the installed SQL assertions for duplicate/missing keys, canceled keys, descriptor drift, exact/conflicting retry, unsupported input and rollback from existing range/fallback/retry fixtures. Exercise native child termination after commit before feedback using the installed workflow, then recheck exact rows and original counts. Absolute LSNs can differ across paired stacks, so test each arm's internal ordering and feedback boundary separately. Coordinate Docker centrally after the M1 gate.

The fresh-subscription M2 candidate passed the paired installed lifecycle, ordered fallback, commit-before-feedback recovery, slot-loss and default archive checks on signed revision a614c49. See the [signed M2 qualification](../qualification/native-direct-followup.md#signed-m2-qualification) for evidence and scope. Keep grouped publication explicitly selected per native subscription. Matched performance qualification remains in Wave 3.

A [15-minute managed baseline on e265957](../performance/managed-grouped-baseline.md) passed both arms with exact rows and feedback at 8 transactions per second. Grouped used 71.6% less combined CPU while application p99 rose from 5.44 to 6.36 ms. The reverse pair also passed. Grouped used 72.5% less CPU while median client latency increased from 1.28 to 2.36 ms. Ordered logged 35 deadlock retries and grouped logged zero. N10 and N11 remain open.

## Wave 3 · qualify the integrated candidate

For native dispatch, reuse the supervisor subscription lock, service-state polling and child cleanup. Select the bootstrap or CDC phase from the durable native activation receipt. Validate slot history against the native replay floor and retain strict timeline equality. Package both native binaries for the opt-in path. Keep controller-owned slot provisioning and cleanup separate from authenticated worker admission and future external leadership fencing.

### M3 · Managed resource admission and visibility

The first increment targets fresh managed native subscriptions on one primary and database. Keep the admission decision in the controller transaction, track reservations for enabled registrations and pass the authenticated generation’s CDC limit to the worker. Report WAL pressure even while stopped. Reject oversized transactions without acknowledging them. [Operator controls and recovery](../guides/native-pressure.md) describe scope and limits.

- [ ] **N10 · Protect the application database** (C, N7 + N9). Own pressure and outage fixtures, direct admission and pressure telemetry. Budget memory, spill disk, retained WAL and copy work per subscription and in aggregate. Expose lag, replay floor, slot health, limits and recovery actions. Test overlapping large transactions, contention, storage outage, spill exhaustion and slot invalidation. Pausing a worker alone cannot bound WAL. Verify alerts, application headroom, safe stop, catch-up and explicit rebuild after history loss. Never skip unpublished changes to relieve pressure.

  The [managed outage fixture](../../tests/local_iceberg/managed_native_outage.py) passed 18 checks using the b5da589 native archive and a325765 checkout with the fixture added. While object storage was offline, five commits inserted 320 source rows. WAL pressure became critical and feedback and receipts stayed fixed. The same generation caught up 1.73 seconds after restoration began. [Local evidence](../evidence/2026-12-19-managed-diagnostics.json) covers a short outage only. For aggregate retention, track the oldest pinned restart position including stopped slots. Avoid summing overlapping WAL distances. Budget snapshot concurrency and estimated bytes separately. Streaming dispatch requires a private selector and explicit grants. Default enablement remains open.

  The [ordinary and streamed outage regressions](../qualification/native-direct-followup.md#storage-outage-and-invalidated-wal-on-13d2c3a) passed with an explicit worker restart after storage recovery and a fresh snapshot after slot invalidation. The [first signed M3 increment on b5da589](../qualification/native-m3-b5da589.md) passed 82 assertions across nine installed fixtures, including concurrent admission, oversized transaction recovery and both slot-loss cases.

  Signed 58523e2 passed [17 installed fixtures](../qualification/native-m3-58523e2.md) including cluster WAL observation, snapshot admission, overlapping transaction pressure, prolonged outage and explicit rebuild. The outage checks establish bounded write continuity. Sustained application latency under faults and installed qualification of physical filesystem admission remain open. The [managed spill design](../design/native-streaming-spill.md) remains a prerequisite for enabling streaming.

  The [filesystem controls](../guides/native-pressure.md) add optional data
  and WAL headroom checks at snapshot reservation. The [bootstrap measurement](../guides/managed-direct.md#register-and-verify)
  checks aggregate JSONB input and reports the separate table storage estimate.
  The PostgreSQL 18.6 preflight fixture in `make test-postgres-fast` passed
  exact bounds, oversized input, permission and publication checks. Installed
  integration and sustained pressure remain open.

  **N10 managed streaming P0 checklist** for the standalone development bundle.
  The broader N10 qualification requirements still apply.

  - [x] Provide production streaming configuration and trusted spill directory provisioning. The [installed administrator configuration](../qualification/m4-development.md#managed-streaming-configuration) uses fixed PostgreSQL-owned paths and scoped grants. Opt-in remains outside the qualified pilot envelope.
  - [x] Grow one transaction reservation incrementally and verify contention, rollback and crash replay. The [installed growth and recovery checks](../qualification/m4-development.md#incremental-spill-and-filesystem-exhaustion) preserved one claim across growth and reconstructed it after either process died.
  - [x] Reclaim abandoned reservations automatically after subscription removal with safe identity pruning. The [installed drop test](../qualification/m4-development.md#dropped-subscription-spill-cleanup) verified rollback, retry under a held lock and cleanup without a replacement supervisor. Only generations with verified bindings participate.
  - [x] Test actual byte and inode exhaustion with a competing allocator during spill and verify recovery. The [private tmpfs tests](../qualification/m4-development.md#incremental-spill-and-filesystem-exhaustion) covered both installed recovery and a partial write after a successful free-space sample.

### Pilot capacity and operations

- [ ] **N11 · Decide pilot capacity** (B, N6 + N10). Freeze the integrated runtime. Compare application-only, journaled and direct modes with matched inputs and batching policies. Report realized batches and all N6 metrics. Repeat the [one-hour reader fixture](../performance/wal-direct-selective-repeat.md#corrected-reader-soak-consistent-reads-failed-drain) at the original caps with maintenance enabled. Require all 28,800 transactions at 8/s within the unchanged 90-second drain, exact final rows, consistent readers, no OOM and bounded recovery. This is a proposed pilot gate for that fixture only. Keep failures visible and rerun after fixes. Record separate limits for wider rows, large transactions and aged mirrors.

  The [one-hour run on signed 58523e2](../qualification/native-m3-58523e2.md#one-hour-managed-reader-qualification) passed with 28,800 original commits, exact final rows, 717 consistent reader statements and a 1.07-second durable-feedback drain. The run used the private reader-session snapshot setting. Retain the base runtime split-read result and keep broader reader qualification open.

  The [four-mode latency diagnostics](../performance/managed-application-latency.md) passed all 16 sustained arms. Grouped added 1.38–1.62 ms to median client latency versus ordered in the fixture, while using 69.2–75.7% less combined CPU and draining in 0.28–1.51 seconds. The difference persists in both protocol and order combinations. Per-application-backend WAL and transport attribution remain open.

  The [managed selective-prelock experiment](../performance/wal-direct-prelock.md#sustained-managed-comparison) passed both ordered pairs at 8/s. It eliminated 21 observed control retries and reduced peak backlog in both orders. CPU rose 8.2–35.3% and drain moved in opposite directions across the pairs. Keep the wrapper private. Any follow-up should measure publisher and maintenance lock hold times and PostgreSQL CPU by phase.

  The [fresh-default candidate on 53a21f7](../qualification/native-direct-default-53a21f7.md#ordered-one-hour-gate) failed the ordered 90-second drain after all 28,800 source commits. The last frontier showed 24,607 published, 4,193 outstanding and no unsafe feedback observation. The 726 reader statements were consistent. [Fixed-batch replays](../qualification/native-direct-default-53a21f7.md#fixed-batch-ordered-diagnostic) measured 0.56 seconds of locking catalog CPU on aged idle mirrors versus 0.085 seconds early, and about 0.09 seconds of aggregate native lock acquisition in each witnessed overlap. Use the aged mirror control to evaluate an ordered catalog optimization before repeating the hour.

  Two matched [private ordered projection replays](../qualification/native-direct-default-53a21f7.md#fixed-batch-ordered-diagnostic) reduced locking catalog CPU 22–26% with exact rows and durable feedback. The reverse pair improved batch wall time by 0.018 seconds. The [uninstrumented runtime comparison](../../experiments/wal_direct/managed_selective_stats/UNINSTRUMENTED.md) uses readers, maintenance and the original caps to measure sustained backlog and drain.

  Both orders of the [15-minute uninstrumented comparison](../qualification/native-snapshot-exporter-829bffc.md#fifteen-minute-ordered-projection-comparison) passed. Projection reduced combined CPU 14.9–27.8% and drain from 32.00 to 3.22 seconds and from 3.88 to 2.93 seconds. Peak backlog moved from 373 to 50 commits and from 98 to 101.

  The [unchanged ordered hour on the private projection runtime](../qualification/native-snapshot-exporter-829bffc.md#one-hour-ordered-reader-gate-on-the-private-runtime) passed with 28,800 original commits, exact rows, 712 consistent reader statements and a 4.79-second durable drain. Review a candidate prerequisite for the supported mutation shape and repeat the installed regression matrix and unchanged gate on that distributable runtime. Retain the packaged-runtime failure and explicit grouped selection.

  The [installable projection profile on signed 36a4e99](../qualification/native-ordered-projection-36a4e99.md)
  passed the unchanged ordered ARM64 hour with 28,800 exact source commits,
  713 consistent reader statements and a 3.88-second durable drain.
  Seventeen local and one remote installed fixtures passed 724 assertions.
  Use this exact runtime for the standalone pilot rehearsal. The installer
  now supports `--verify-profile ordered-projection` to check the prerequisite
  before copying files. The local [installer tests](../../tests/qualification/test_installed_profile.py)
  cover a wrong profile and changed libraries. Capacity for
  broader table shapes, workloads and architectures remains open.

- [ ] **N12 · Prepare and run the standalone pilot.** Complete the default package and operator documentation before the pilot. Validate a fresh direct registration, explicit journaled coexistence and remote replication, publication immutability, bounded launch and retry failure, reader consistency, explicit rebuild, and reader cutover and rollback. Test the exact installed package and reader prerequisites. Retire unpublished upgrade paths from the package. Preserve pinned development evidence and validate fresh restore separately. Follow the [managed direct guide](../guides/managed-direct.md).

  The [signed 53a21f7 archive](../qualification/native-direct-default-53a21f7.md#installed-correctness-and-recovery) passed 345 assertions across 15 installed fixtures, including the remote journaled fresh restore. A separate [reader cutover and rollback rehearsal](../qualification/native-direct-default-53a21f7.md#reader-cutover-and-rollback-rehearsal) passed 35 assertions on the same archive. Deployment routing and the sustained ordered capacity gate remain open.

  The [application routing runbook](../guides/managed-direct.md#switch-application-readers-and-roll-back) gives the quiet-boundary checks, pool session recycling and rollback procedure. Run it through the actual application pool before pilot traffic moves.

  The [signed live-exporter candidate](../qualification/native-snapshot-exporter-829bffc.md) passed installed native correctness and pressure fixtures, the remote journaled fresh restore, and focused exporter-loss, snapshot admission and reader checks.

## Beyond the pilot

- [ ] **N13 · Expand native coverage** (A and C, N12). Deliver resumable large snapshots with safe concurrent WAL reconciliation, then guarded schema evolution in separate changes. Force restarts at each durable boundary. Verify no omissions, duplicate effects or partial visibility. Test nullable additions and concurrent incompatible changes, and keep unsupported mutations fail-closed. Requalify affected workloads.

  [Automatic nullable additions](../qualification/m4-development.md#automatic-nullable-additions) passed local ordered publication on stock and patched pg_lake, including queued WAL and restricted source ownership. The [typed and streamed tests](../qualification/m4-development.md#typed-additions-and-streamed-replay) cover a worker restart with queued old and new descriptors. [Backend crashes](../qualification/managed-recovery.md#nullable-append-across-backend-crashes) and [contention and storage loss](../qualification/schema-contention.md) passed with paused CDC. [Two-table lock recovery](../qualification/schema-contention.md#cross-table-appends-with-active-cdc)
  and [interleaved streamed appends](../qualification/schema-interleaved.md#recheck-after-deferring-approval-until-commit)
  passed on bounded local fixtures. A [short storage outage during live DDL](../qualification/schema-outage.md)
  preserved both acknowledgement boundaries on [stock and patched pg_lake](../qualification/stock-development.md).
  [Backend crashes and interrupted streams](../qualification/stock-development.md#recovery-and-live-reader-monitoring)
  passed on both local runtimes. Sustained contention, prolonged outages and hosted qualification remain open.

  Private [PostgreSQL fixtures](../qualification/native-direct-default-53a21f7.md#follow-up-feature-validation) verified exporter lifetime, reservation fencing, resumable bigint keyset chunks and the decoded schema-marker boundary. The snapshot keeper retained the source snapshot and guard after killing the copier. The bounded heap activation verified exact coverage, atomic visibility and commit-outcome recovery.

  Managed bounded bootstrap binds its reservation to the authenticated generation, exact source guard transaction and live logical exporter at its assigned slot boundary. A [private Iceberg fixture](../qualification/native-direct-default-53a21f7.md#follow-up-feature-validation) moved a verified staged relation into the reserved namespace with ownership and a private receipt in one transaction. A [private PostgreSQL fixture](../../tests/direct_management/README.md#authenticated-copier-replacement) verified that an authenticated replacement copier resumes from the committed chunk boundary on the original snapshot. The [resumable copy design](../design/native-resumable-copy.md) specifies how to connect the keeper and authenticated handoff to managed admission, verify coverage in bounded pages, and bind activation to the production receipt and retained WAL handoff.

  The installed `--worker` fixture exercised keeper creation, automatic copier backend replacement, verification and activation for one bounded bigint-keyed heap. The worker replayed a retained transaction and published a subsequent transaction on the same slot, target and generation. A disconnected verifier resumed at page two. Killing the initializer during page two caused a fresh copy under the same supervisor. The [private scale run](../qualification/m4-development.md#private-keeper-input-limits) replaced a copier after 128 pages and completed all 245 pages at both private limits. The [concurrent write check](../qualification/m4-development.md#keeper-pressure-and-concurrent-writes) repeated that recovery with a retained mixed transaction and checked filesystem and retained WAL refusals in a separate fixture. The [indexed readback run](../qualification/m4-development.md#indexed-readback-and-activation-recovery) measured temporary files, memory and retained WAL through activation. The installed worker recovered after initializer death at the pending receipt and after an invalid activation reply on the final retry. The [supervisor recovery and varied input checks](../qualification/m4-development.md#supervisor-recovery-and-varied-input) covered native startup lock contention, supervisor death at the pending receipt and 21 retained source commits with two text profiles. The [two-table test](../qualification/m4-development.md#two-table-snapshot-handoff) resumed the second heap after copier death and activated both mirrors together. The [typed and mixed snapshot checks](../qualification/m4-development.md#integer-keys-and-mixed-table-sizes) covered smallint, integer and bigint keys, nullable scalar columns, a retained key change and one export for three heaps including an empty heap. The [32-table run](../qualification/m4-development.md#keeper-input-measurement-and-32-heaps) verified atomic visibility and two cross-table publications. Administrator input measurement matched both installed snapshots. The PostgreSQL fixture rejected 33 heaps. The [managed opt-in run](../qualification/m4-development.md#delegated-native-creation-and-recovery) exercised CREATE, DISABLE, ENABLE and DROP using a delegated non-superuser login. The [administrator run](../qualification/m4-development.md#sql-managed-native-administration) also exercised worker creation and password rotation without a file or per-subscription provider binding. A provider still installs the extension and binaries, grants administration and supplies a replication identity. Aiven availability and qualification, combined table and input limits, sustained resource use, further crash boundaries and additional source shapes remain open. [Installed worker handoff probe](../../tests/local_iceberg/managed_snapshot_handoff.py)
- [ ] **N14 · Decide native production promotion** (integrator, N13). Freeze the exact proposed distribution. Qualify contention, sustained maintenance, storage growth, outages, disk and power loss, failover and coordinated restore on the proposed deployment. Document recovery objectives, unsupported topologies and measured capacity. Require independent direct evidence for the proposed scope and route candidate packaging, both architectures, the 24-hour soak, security and signing through the [release gates](release.md). A passing journal suite cannot qualify direct publication. The production release still requires a separate decision.

### External writer decision after native delivery

Defer implementation and dependency selection until N14. Start with an isolated interoperability study using external-owned tables and read-only pg_lake attachments. Test updates, delete files, schema changes, snapshot refresh and maintenance. Compare OLake and a dedicated writer against N11 before choosing a stack. An independent CDC engine may own capture too. Document that distinction before assuming reuse of the Rust receiver. Require durable commit lookup, ambiguous-reply recovery, retention-safe replay, fencing and an explicit multi-table visibility guarantee before enabling WAL feedback. Reject unsupported guarantees. Never alternate writers on the same target.

## Integration and evidence rules

Merge N3 baseline fixtures before N1 and rerun them on N1. Review N4 before touching persistent state. Preserve N2's original control while integrating N6 and N7 separately. Rebase each task on its merged prerequisites. Only the integrator checks off tasks, with a commit and linked test or report. If an experiment fails, record its outcome and keep dependent promotion blocked.

Run `make check` and `cargo test --workspace --all-features --locked` for implementation changes. For native candidates also run the following Make targets on their documented pinned runtimes. Run them individually so a failed case remains visible.

| Coverage | Targets |
|---|---|
| Default journal | `local-iceberg-logical-regression-test`, `local-iceberg-recovery-test` |
| Direct publication | `local-iceberg-wal-direct-test`, `local-iceberg-wal-direct-coalescing-test`, `local-iceberg-wal-direct-snapshot-test` |
| Replay and failure | `local-iceberg-wal-direct-streaming-test`, `local-iceberg-wal-direct-contract-test`, `local-iceberg-wal-direct-outages-test`, `local-iceberg-wal-direct-retry-test` |

Record source commits, worker features, patch hashes, image digests, library hashes, hardware limits, workload, exact commands and final row/checkpoint checks. Index compact [performance](../performance/README.md) or [qualification](../qualification/README.md) reports and follow [evidence retention](../evidence/README.md). Do not commit raw logs or overwrite previous failures.
