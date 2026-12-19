# Journaled and direct publication

The goal is to mirror ordinary PostgreSQL tables into pg_lake Iceberg tables. A primary deployment is one PostgreSQL instance and database containing both the application heaps and their Iceberg mirrors, with pgduck and object storage as prerequisites. A separate destination PostgreSQL remains an available topology for the journaled path.

## Two publication paths

| Contract | Journaled publication | Direct publication |
| --- | --- | --- |
| Current state | Packaged default beta pipeline | Optional feature-gated prototype; not a managed production mode |
| Deployment | Same-instance loopback or remote source | Current qualification covers same-instance/same-database |
| Data path | Logical decoding → durable PostgreSQL journal → native Iceberg writes | Logical decoding → native Iceberg writes; no durable bulk row-data journal |
| WAL acknowledgement | After durable journal admission | After final data and publication checkpoint commit together |
| Replay before publication | Durable journal plus source continuity checks | Retained source WAL; streamed spill is disposable and never authorizes acknowledgement |
| Outage trade-off | Capture and publication can progress independently within journal/retention limits | Slow or unavailable final storage retains source WAL and increases replay/backlog pressure |

Direct publication still has a worker, small PostgreSQL control/checkpoint state, native metadata writes and temporary/spill files. Removing the durable bulk journal does not remove native Iceberg write, conversion, catalog or maintenance costs.

## Native delivery and future writers

The [native direct delivery plan](../roadmap/native-direct.md) targets managed direct publication into pg_lake tables using the local PostgreSQL catalog. Capture determines what can be replayed and acknowledged. The writer determines how a batch becomes visible and how to verify the outcome. Keep these decisions separate. Both current paths use pg_lake. No external writer or runtime switch is implemented.

Keep one writer per mirror. In the [Polaris alternating-writer experiment](../qualification/polaris-alternating-writers.md), the next pg_lake INSERT omitted a previously committed external append from the current snapshot. A future external writer would own separate tables with read-only pg_lake attachments. Its recovery and multi-table visibility contract needs independent qualification.

## Intended direct support

The intended product path includes consistent initial copy followed by continuous INSERT/UPDATE/DELETE, key changes and TRUNCATE; bounded atomic handling of large/streamed transactions; safe restart/replay and unknown-COMMIT reconciliation; explicit ownership and credentials; subscription lifecycle and health/lag/pressure reporting; guarded schema changes; and documented retention, rebuild and resource limits. These are requirements to qualify, not a claim of parity with the packaged pipeline today.

The prototype already has bounded snapshot bootstrap, coalescing, streamed spill/replay, atomic checkpoint/final publication, confirmed-deadlock retry and bounded outage/history-loss recovery fixtures. Managed direct lifecycle, general DDL, large resumable snapshots, production privilege/resource admission and broader failover/soak qualification remain open. See the [active roadmap](../roadmap/replication.md).

## Read the implementation and evidence

Native reader visibility has its own [qualification finding](../performance/wal-direct-selective-repeat.md):
the coordinated baseline can mix committed epochs in a READ COMMITTED
cross-table statement. A guarded read-snapshot repair remains experimental.
Its corrected reader run preserves the cross-table invariant but still misses
the sustained-load drain deadline. Exact packaged-runtime reader qualification
remains open in [release gate G3](../roadmap/release.md).

- [Run the private prototype](../../experiments/wal_direct/README.md).
- [Snapshot bootstrap and recovery](../qualification/wal-direct-snapshot.md).
- [Streamed transactions and replay floor](../qualification/wal-direct-streaming.md).
- [Deadlock recovery and unknown outcomes](../qualification/wal-direct-deadlock-recovery.md).
- [Current native lock experiment](../performance/wal-direct-prelock.md): the local 6/second run improves CPU and lag; the full 8/second run still misses its drain deadline. These are bounded observations, not production capacity limits.
- [Selective mutation statistics](../performance/wal-direct-selective-stats.md): the follow-up candidate passes the bounded 8/second run with a 3.40-second drain; at 6/second, total CPU is slightly higher than the historical coordinated baseline. Repetition and longer qualification remain open.
- [Journal alternatives and acknowledgement contracts](wal-backed-iceberg-options.md).
- [Proposed write-path experiments](../roadmap/direct-write-path.md).

The optional source-push change-log transport is a different design: capture publishes intermediate logs and an importer feeds the journal. Local direct publication does not require those logs, that importer or another PostgreSQL instance.
