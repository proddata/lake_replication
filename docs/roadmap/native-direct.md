# Deliver managed native direct publication

**Plan as of 19 December 2026.** Finish the direct WAL path for one PostgreSQL instance and database, with pg_lake as the sole writer to each mirror and the local PostgreSQL catalog as commit authority. The first milestone is an opt-in managed pilot. Production promotion requires separate evidence. The packaged journaled path stays the default throughout this plan.

This is the owning checklist for direct delivery in the [replication roadmap](replication.md). Read the [publication contracts](../design/direct-publication.md) and [prototype instructions](../../experiments/wal_direct/README.md) first. Work starts from the prototype at `2051e5d`. Existing bounded snapshot, spill, replay, retry and crash fixtures are regression baselines.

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

> Implement only the assigned task in docs/roadmap/native-direct.md. Read AGENTS.md, the task dependencies and linked contracts first. Keep the journaled default and existing prototype controls working. Use the assigned files and a private fixture. Return the commit, changed paths, commands, pass and failure evidence, remaining risks and the contract needed by the next task. Report a missing prerequisite explicitly. Leave checklist and release decisions to the integrator.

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

| Task | Status | Remaining blocker | Evidence |
| --- | --- | --- | --- |
| N9.1 | Implemented | Verify final bundle upgrade and default behavior. Owner: registration. | Installed CREATE accepted native mode and journal remained the default. |
| N9.2 | Partial | SQL control plane must bind actual targets in the snapshot transaction and qualify claim cleanup and conflicts. | Installed ownership and native OID binding passed. |
| N9.3 | Registration reached | Registration owns the extension CREATE hook, source binding, scoped control installation and controller slot provisioning. Depends on N9.1–2. | Accept only eligible local publications and reserve the scope atomically. |
| N9.4 | Partial | Supervisor owns native dispatch under the existing subscription lock. Depends on N9.3. | Reuse mode guard and phase classifier. Start the native path with no journal fallback. |
| N9.5 | Partial | Initializer and supervisor must commit ownership with activation and select CDC from the committed receipt. Depends on N9.3–4. | Scoped snapshot and committed-retry fixtures passed. |
| N9.6 | Partial | Direct worker and supervisor must support continuous ordered CDC with authenticated write fencing. Depends on N9.5. | Private writer and replay-floor regression coverage exist. |
| N9.7 | Open | Lifecycle SQL and supervisor must fence stop and resume and retain claims. Depends on N9.6. | Stop leaves results stable and resume catches up exactly. |
| N9.8 | Partial | Supervisor must restart children from durable state and expose permanent failure. Depends on N9.6. | Standalone reconnect and lost-reply recovery passed. |
| N9.9 | Open | Extension DROP and controller must stop workers, remove owned slot and release claims. Depends on N9.7. | Published mirrors survive DROP. |
| N9.10 | Reached registration | Qualification owns the installed product fixture. Depends on N9.1–9. | Bundle, create, snapshot, CDC, stop, resume, worker restart, feedback, drop and journal coexistence pass in one run. |

The first installed M1 run built and installed the native bundle, started the default journal subscription, created the populated source and publication, and registered native mode through CREATE SUBSCRIPTION. Automatic snapshot was the first failing acceptance step. The supervisor's source credential query failed with permission denied for schema lake_replication. The native control plane needs subscription-scoped credential and service admission, packaged worker preparation, and fenced publication before snapshot-to-CDC can be verified. The fixture retains the run under project `lake-push-probe-20261219-171532-2f314ea5`.

Installed acceptance passed through automatic snapshot, CDC, exact mutations, stop, resume, worker restart, durable WAL feedback, drop and continued journal publication in project lake-push-probe-20261219-191734-ca528d84. The previous run reached durable WAL feedback and failed scoped schema cleanup. The passing bundle binds each control schema by OID and removes it on native registration deletion. M1 qualification still requires the safety and packaging regressions.

### M2 · Managed grouped publication

The smallest viable change is inside the scoped SQL writer. Keep the current receiver, PendingBatch, Native::commit, Writer trait and fenced public publish signature. The worker already submits original mutations, transaction count, previous position, last commit and end positions. The scoped installer renders an ordered template and the fenced wrapper calls publish_internal. Place the fold and eligibility helpers beside the maintained writer template and call them inside publish_internal. Keep the experimental overlays as evidence. Avoid deploying their superuser checks, experimental settings or replacement progress functions.

Use a controller-authorized per-subscription strategy with ordered as the default. Read it inside the fenced transaction after authenticated admission and under the same lifecycle lock. Avoid a worker-controlled GUC as the authority for opting in. Keep the same bounds of 32 source commits, 4,096 source changes and 8 MiB. Enable bounded coalescing in the paired acceptance arms with identical settings where grouping across commits needs coverage. Leave managed streaming eligibility unchanged.

Use one transaction and one receipt algorithm shared by both strategies. Preserve the original flat JSON payload and count and bind the receipt to previous, commit and end LSNs. A changed strategy must not change retry identity. Exact retry checks must precede applicability and starting-state checks. The existing ordered receipt only hashes payload and cannot establish that an old latest receipt had identical positions/count. Resolve the upgrade explicitly by having the upgraded runtime reject a same-end legacy retry and reconcile from durable replay state. Verify this against restart behavior. Keep effects, original count, publication count and replay floor updates in the same transaction. A flat batch does not retain intermediate boundaries, so keep the original supported current-state contract and avoid claiming transaction-history identity.

Factor descriptor/mapping and native lock validation so it runs before the fold reads the target. Keep all required native locks, ownership and descriptor checks. Port the bigint range and exact starting multiplicity logic from candidate_validation.sql, including canceled keys. Retain full-row and qualified key eligibility. The first grouped candidate can stay limited to confirmed complete rows and fixed keys. Any ordered fallback should be a classified pre-DML branch that reuses the qualified original path. Never catch an apply failure and rerun in order. Keep unsupported shapes fail-closed until specifically qualified. No Rust mutation transformation or extra journal writes are needed.

Use managed_native.py as the installed product entry point for a differential pair. Run ordered and grouped from identical starting state and deterministic per-window inputs, with enough outstanding commits to exercise batching. Assert exact multiset equality, original source counts, durable checkpoint/floor and bounded feedback. Verify grouped selection and a cancellation path with a lightweight per-publication assertion so the pair cannot pass by using ordered twice. Reuse test_consolidation.py randomized chains and port the installed SQL assertions for duplicate/missing keys, canceled keys, descriptor drift, exact/conflicting retry, unsupported input and rollback from existing range/fallback/retry fixtures. Exercise native child termination after commit before feedback using the installed workflow, then recheck exact rows and original counts. Absolute LSNs can differ across paired stacks, so test each arm's internal ordering and feedback boundary separately. Coordinate Docker centrally after the M1 gate.

## Wave 3 · qualify the integrated candidate

For native dispatch, reuse the supervisor subscription lock, service-state polling and child cleanup. Select the bootstrap or CDC phase from the durable native activation receipt. Validate slot history against the native replay floor and retain strict timeline equality. Package both native binaries for the opt-in path. Keep controller-owned slot provisioning and cleanup separate from authenticated worker admission and future external leadership fencing.

- [ ] **N10 · Protect the application database** (C, N7 + N9). Own pressure and outage fixtures, direct admission and pressure telemetry. Budget memory, spill disk, retained WAL and copy work per subscription and in aggregate. Expose lag, replay floor, slot health, limits and recovery actions. Test overlapping large transactions, contention, storage outage, spill exhaustion and slot invalidation. Pausing a worker alone cannot bound WAL. Verify alerts, application headroom, safe stop, catch-up and explicit rebuild after history loss. Never skip unpublished changes to relieve pressure.

  The [ordinary and streamed outage regressions](../qualification/native-direct-followup.md#storage-outage-and-invalidated-wal-on-13d2c3a) passed with an explicit worker restart after storage recovery and a fresh snapshot after slot invalidation. Managed recovery and resource admission remain open.

- [ ] **N11 · Decide pilot capacity** (B, N6 + N10). Freeze the integrated runtime. Compare application-only, journaled and direct modes with matched inputs and batching policies. Report realized batches and all N6 metrics. Repeat the [one-hour reader fixture](../performance/wal-direct-selective-repeat.md#corrected-reader-soak-consistent-reads-failed-drain) at the original caps with maintenance enabled. Require all 28,800 transactions at 8/s within the unchanged 90-second drain, exact final rows, consistent readers, no OOM and bounded recovery. This is a proposed pilot gate for that fixture only. Keep failures visible and rerun after fixes. Record separate limits for wider rows, large transactions and aged mirrors.

- [ ] **N12 · Run the managed pilot** (D and integrator, N11 and all prior tasks). Publish an operator runbook and a pinned opt-in pilot build with explicit constraints. Demonstrate clean installation, upgrades with existing journal subscriptions, monitored replication, credential rotation, controlled rebuild and rollback. Rehearse the recovery procedure from the runbook. Record the candidate decision, remaining restrictions and rollback trigger. Leave the default package unchanged.

## Beyond the pilot

- [ ] **N13 · Expand native coverage** (A and C, N12). Deliver resumable large snapshots with safe concurrent WAL reconciliation, then guarded schema evolution in separate changes. Force restarts at each durable boundary. Verify no omissions, duplicate effects or partial visibility. Test nullable additions and concurrent incompatible changes, and keep unsupported mutations fail-closed. Requalify affected workloads.
- [ ] **N14 · Decide native production promotion** (integrator, N13). Freeze the exact proposed distribution. Qualify contention, sustained maintenance, storage growth, outages, disk and power loss, failover and coordinated restore on the proposed deployment. Document recovery objectives, unsupported topologies and measured capacity. Require independent direct evidence for the proposed scope and route candidate packaging, both architectures, the 24-hour soak, security and signing through the [release gates](release.md). A passing journal suite cannot qualify direct publication. Changing the default requires a separate release decision.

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
