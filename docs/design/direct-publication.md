# Journaled and direct publication

The goal is to mirror ordinary PostgreSQL tables into pg_lake Iceberg tables. A primary deployment is one PostgreSQL instance and database containing both the application heaps and their Iceberg mirrors, with pgduck and object storage as prerequisites. A separate destination PostgreSQL remains an available topology for the journaled path.

## Two publication paths

| Contract | Journaled publication | Direct publication |
| --- | --- | --- |
| Fresh registration | Explicit journaled selection | Default in the fresh-install package |
| Deployment | Same-instance loopback or remote source | Current qualification covers same-instance/same-database |
| Data path | Logical decoding → durable PostgreSQL journal → native Iceberg writes | Logical decoding → native Iceberg writes; no durable bulk row-data journal |
| WAL acknowledgement | After durable journal admission | After final data and publication checkpoint commit together |
| Replay before publication | Durable journal plus source continuity checks | Retained source WAL; streamed spill is disposable and never authorizes acknowledgement |
| Outage trade-off | Capture and publication can progress independently within journal/retention limits | Slow or unavailable final storage retains source WAL and increases replay/backlog pressure |

Managed journal destination sessions promote an inherited
`synchronous_commit=off` to `on` before any journal work. This keeps source
feedback behind a locally flushed journal commit. Other commit settings
are preserved. The application chooses the durability of its own writes.

Direct publication still has a worker, small PostgreSQL control/checkpoint state, native metadata writes and temporary/spill files. Removing the durable bulk journal does not remove native Iceberg write, conversion, catalog or maintenance costs.

With [additive schema evolution](../guides/managed-direct.md#add-nullable-columns-in-development),
an event trigger changes the bound mirror and its mapping in the source DDL
transaction. This can expose the new schema before earlier source rows reach
Iceberg. A subscription stores exact earlier descriptors until teardown.
The worker checks each incoming relation against the current or recorded
descriptors and applies rows by column name. Older inserts leave added
columns null and older updates touch only supplied fields. The DDL path
never advances WAL feedback or the publication receipt. Strict subscriptions
keep their original descriptor check.

PostgreSQL can stream an uncommitted append before its mapping is visible
to the worker. For managed additive streams only, a longer descriptor
matching the entire current prefix can enter private spill. Only the
owning transaction can use this pending shape. The capture process tracks
up to 64 pending descriptors with a combined wire size bounded by one
chunk. It requires exact registration of every pending shape at stream
commit before publication. Aborts invalidate affected cached versions.
[Installed stream checks](../qualification/schema-interleaved.md#recheck-after-deferring-approval-until-commit)

For a proposed multi-node deployment, see the [Patroni failover plan](../roadmap/patroni.md). It covers leader-only publication, logical slot continuity and fencing across nodes. The current standalone results do not qualify automatic takeover.

## Native delivery and future writers

The [native direct delivery plan](../roadmap/native-direct.md) targets managed direct publication into pg_lake tables using the local PostgreSQL catalog. Capture determines what can be replayed and acknowledged. The writer determines how a batch becomes visible and how to verify the outcome. Keep these decisions separate. Both current paths use pg_lake. No external writer or runtime switch is implemented.

Keep one writer per mirror. In the [Polaris alternating-writer experiment](../qualification/polaris-alternating-writers.md), the next pg_lake INSERT omitted a previously committed external append from the current snapshot. A future external writer would own separate tables with read-only pg_lake attachments. Its recovery and multi-table visibility contract needs independent qualification.

The [asynchronous publication investigation](../roadmap/async-publication.md) proposes longer batching windows under the existing acknowledgement rules.

## Intended direct support

The intended product path includes consistent initial copy followed by continuous INSERT/UPDATE/DELETE, key changes and TRUNCATE; bounded atomic handling of large/streamed transactions; safe restart/replay and unknown-COMMIT reconciliation; explicit ownership and credentials; subscription lifecycle and health/lag/pressure reporting; guarded schema changes; and documented retention, rebuild and resource limits. These are requirements to qualify, not a claim of parity with the packaged pipeline today.

Managed direct has bounded snapshot bootstrap, coalesced publication, atomic publication receipts, retry and history-loss fencing, and subscription-scoped identity and resource admission. The bounded copy binds the live source guard and temporary exporter to its reservation. Private installed fixtures cover copier replacement through Iceberg activation and [ordered streamed publication with replay](../qualification/m4-development.md#private-managed-streaming-follow-up). The supervisor defaults to non-streamed capture. The development bundle provides [administrator opt-in and trusted spill provisioning](native-streaming-spill.md#configuration-and-provisioning). General DDL, large resumable snapshots and broader storage, failover and soak qualification remain open. [Managed direct roadmap](../roadmap/native-direct.md)

## Read the implementation and evidence

The coordinated baseline can mix committed epochs in a READ COMMITTED cross-table statement. The local catalog prerequisite adds a guarded statement snapshot for dedicated reader logins. The installed reader smokes verify the prerequisite hashes and consistent statements through that authenticated profile. The ordered one-hour run kept reader statements consistent and missed the durable drain. Broader reader qualification remains part of release gate G3. [Original reader finding](../performance/wal-direct-selective-repeat.md) · [Installed one-hour result](../qualification/native-direct-default-53a21f7.md#ordered-one-hour-gate) · [Release gates](../roadmap/release.md)

- [Run the private prototype](../../experiments/wal_direct/README.md).
- [Snapshot bootstrap and recovery](../qualification/wal-direct-snapshot.md).
- [Streamed transactions and replay floor](../qualification/wal-direct-streaming.md).
- [Deadlock recovery and unknown outcomes](../qualification/wal-direct-deadlock-recovery.md).
- [Current native lock experiment](../performance/wal-direct-prelock.md): the local 6/second run improves CPU and lag; the full 8/second run still misses its drain deadline. These are bounded observations, not production capacity limits.
- [Selective mutation statistics](../performance/wal-direct-selective-stats.md): the follow-up candidate passes the bounded 8/second run with a 3.40-second drain; at 6/second, total CPU is slightly higher than the historical coordinated baseline. Repetition and longer qualification remain open.
- [Journal alternatives and acknowledgement contracts](wal-backed-iceberg-options.md).
- [Proposed write-path experiments](../roadmap/direct-write-path.md).

The optional source-push change-log transport is a different design: capture publishes intermediate logs and an importer feeds the journal. Local direct publication does not require those logs, that importer or another PostgreSQL instance.

## Historical ownership design (N4)

This proposal targets N9. The [transactional SQL model](../../tests/direct_management/ownership.sql) exercises constraints in temporary tables. It does not install a migration or exercise launcher concurrency.

### Registration and upgrade

* Add a non-null publication path to launch configuration, defaulting to journaled on upgrade and new subscriptions. Direct requires explicit opt-in at creation, a local source and database, a local catalog and a compatible worker build. Derive the native writer from this supported combination. Reject unknown writers, external catalogs and in-place path changes even while stopped. Never infer a path from worker availability.
* Replace the prototype singleton with one progress row per subscription. Keep the existing source system, database, timeline, slot and publication binding, plus a stable stream identity distinct from the worker generation. Key descriptors by subscription and source relation. Bind each target to one subscription across both paths. A target claim reserves its relation OID while the relation exists. Guard DDL, verify the descriptor and reject recreation under the same name. Backfill existing claims before enabling direct registrations. Report conflicts and leave direct disabled until resolved. Preserve all journal checkpoints and workers. Private prototype rows require explicit rebuild into fresh targets.
* Only administrators register, map, rotate and drop. Bind the worker login to the subscription server-side before granting credential lookup and execution of scoped operations. Session settings alone cannot establish identity. Until [credential isolation](../roadmap/security.md) is implemented, restrict the pilot to a single trusted domain. Keep secrets out of launch arguments, metrics and errors.

### Lifecycle and commit protocol

1. Register stopped. Reserve the target and source slot binding before bootstrap. Start only after validating the binding and limits. A single supervisor leases the subscription. Export a bounded snapshot and initialize the mirror and both positions atomically. No feedback on a failed bootstrap.
2. On every copy commit, publication or floor advance, assert the running service and generation in the same transaction using the [existing lock order](../../migrations/0028_initial_copy_leases.sql). Lock the direct progress row, verify stream identity, both prior positions and target ownership before mutation. Commit effects and progress together. Reject a missing, stale or stopped owner. A lock conflict retries only after a confirmed abort. A lost response requires reconciliation on a new connection.
3. Ordinary publication advances replay and publication together. An earlier open stream pins replay even when a later transaction publishes. Persist a floor-only advance when safe. On restart read both durable positions, revalidate slot history and replay from the floor, skipping committed effects. Require rebuild on lost history. Never use the last published LSN alone for feedback during streamed replay.
4. Stop or rotate by fencing the old generation under the service and launch locks. Wait for in-flight commits before declaring stop complete. Release locks before reaping workers. Retain claims and positions. Restart with a new generation and validated credentials. Expose desired and actual state, stream identity, generation, published and replay positions, lag, pressure and sanitized last failure separately from journal metrics.
5. Drop fences first. Stop workers, retain pending cleanup with the original source binding, then reclaim only the owned slot after revalidation. Keep claims until cleanup succeeds. Preserve existing mirrors unless explicitly removed by the operator. Never reuse an abandoned stream's progress for a new target. Rollback to journal-only binaries requires removing direct launch entries first.

The [concurrent lifecycle fixture](../../tests/direct_management/README.md) complements the sequential N4 model. It uses a heap ledger to check generation and progress fencing across sessions.

N9 must exercise real concurrent takeover, stop during publication, grants, slot cleanup failure, upgrade and crash recovery. The original N4 model checks sequential state transitions only.

### Worker grants for the managed implementation

Use a subscription-bound sink login with EXECUTE on scoped admission, descriptor lookup, publish and replay-floor functions. Those functions resolve the subscription from server-side authorization and verify the session login, stream, generation and running state before accessing the mapping or targets. Grant the login neither direct DML on the progress tables or mirrors nor access to unfenced internal apply functions. Put privileged operations behind a dedicated function owner with a fixed search path, explicit object qualification and PUBLIC execution revoked. Keep lifecycle transitions and slot cleanup on the controller side.

The source replication login needs PostgreSQL's REPLICATION attribute. That attribute grants replication capabilities beyond one publication. Keep its credentials separate from the sink login and treat source credential isolation as a deployment boundary. Test unrelated subscription reads and writes, direct internal apply, forged generation, and attempts to stop or advance a stream from the wrong login before enabling the managed path.
