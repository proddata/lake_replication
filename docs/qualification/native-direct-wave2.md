# Native direct Wave 2 local checks

19 December 2026 · arm64 Docker Desktop · private same-database fixtures. See the [local manifest](../evidence/2026-12-19-native-wave2.json) for image IDs, file hashes and SHA-256 of each local results.json under .qualification. Tests used b64a6cbf350c7c20d306e8121fd11c28f8ee5ad5 plus the indicated worktree changes. The guard image rebuilds the [prototype workers](../../experiments/wal_direct/Dockerfile) with wal-direct-prototype over wave1-durable. The batch image replaces only the direct apply executable over that guard image. The separate reader and stage images retain the [Wave 1](native-direct-wave1.md) workers. Use the storage image digests in the manifest throughout.

## Bootstrap and recovery

Run [direct_contract_bootstrap.py](../../tests/local_iceberg/direct_contract_bootstrap.py) against wave1-durable and wave2-guard. Each passed 17 checks per role. Inherited synchronous_commit=off became on and remote_apply remained remote_apply. Observers saw the same transaction for the two mappings, activation and deferred commit trigger. Retrying after an injected exit after COMMIT preserved the snapshot checkpoint and slot position. A pending marker then appeared exactly once. The test does not simulate a synchronous standby, power loss or an actual network partition.

With wave2-guard, make local-iceberg-wal-direct-snapshot-test passed 30 checks. Running with WAL_DIRECT_SNAPSHOT_CASE=resume_guards passed 20. The existing initializer could overlook a dropped target because an inner join omitted missing relations. The updated [initializer](../../worker/src/direct_init.rs) checks live mappings against snapshot and publication membership, descriptors and saved shapes in one query. It refused a publication filter, source identity and type changes, a target default and a dropped target. Rejections preserved progress. Restoring compatible definitions allowed recovery. This check applies at reconciliation time. Concurrent DDL after that point and managed generation fencing remain open. The default journal recovery target passed 15 checks on this image.

## Reader consistency

Follow the [matrix commands](../../experiments/wal_direct/read_snapshot/README.md) with wave1-read_snapshot and WAL_DIRECT_PRELOCK=1. The private statement snapshot path at READ COMMITTED and the REPEATABLE READ control each passed 15 checks. Each ran 2,000 native statements and 2,000 heap controls across joins and scalar subqueries, direct and prepared. No split epochs were observed. Writers committed 110 and 113 times respectively. Reused plans saw the final epoch. This native writer fixture excludes the WAL publisher, table autovacuum and schema changes.

## Higher transaction cap

The [isolated A2 experiment](../../experiments/wal_direct/batch_capacity/README.md) passed 25 checks on wave2-batch. One draft image build failed its expected edited-source hash check. The final recipe verifies both hashes and the offline test verifies that only the ceiling changes. With identical counts of 129 preloaded two-table transactions, the default used five publications (32, 32, 32, 32, 1) and the opt-in cap used two (128, 1). Both layers rejected 129 as a cap. Restart after a committed 128-transaction batch before feedback avoided duplicate effects. Row and byte pressure still triggered earlier publication. These insert checks do not measure sustained throughput, mixed-update cost or five-minute freshness. The packaged path and the standard prototype retain their existing settings.


## Follow-up evidence

The [catalog investigation](../performance/wal-direct-late-catalog.md#n6-controlled-file-count-experiment) records the four short diagnostic runs and the earlier failed sustained drain. The timed runs finished before the additional regression work. Repository checks, 22 offline performance tests and the all-features locked Rust suite passed. Two Rust tests requiring separate server and TLS fixtures were ignored.

The batch image passed the existing coalescing suite (52 checks) and default journal recovery (15). On wave1-read_snapshot, the [managed journal fixture](../../tests/local_iceberg/wal_direct_read_snapshot_journal.py) passed types (18), full identity (18) and lifecycle (21) with selective statistics and statement snapshots enabled. All 19 Wave 2 runs in the manifest completed cleanup and passed 362 checks in aggregate, including repeated controls. These local checks leave concurrent maintenance, managed takeover, live DDL and power loss open.
