# Native direct Wave 1 local checks

19 December 2026 · arm64 Docker Desktop · experimental same-database publication. The [run manifest](../evidence/2026-12-19-native-wave1.json) records local result directory names under `.qualification`, SHA-256 of each results.json, harness revisions, image IDs and diagnostic library hashes. Raw artifacts remain local. These runs do not qualify a distribution.

## Recovery finding

With a worker role defaulting to asynchronous commit, the original worker advanced slot feedback after ordinary and streamed progress updates observed with `synchronous_commit=off`. The [recovery fixture](../../tests/local_iceberg/direct_contract_recovery.py) passed 61 of 62 checks on that worker. The failure demonstrates a durability risk. No corruption was observed. Commit `f875357` changes an inherited off setting to on at connection setup for direct apply and initialization. The fixture saw on for publication and replay writes in both modes on the repaired worker. Separate bootstrap observation, power loss and live stale-worker fencing remain open under N5 and N9.

The [private writer](../../worker/src/direct_writer.rs) in `225084e` accepts a borrowed batch or bounded spill input. The receiver selects the feedback position and can keep sending the previous safe position during work. After an ambiguous result, restart reads durable progress before replay. An open earlier transaction may hold the replay floor behind published progress. The test double covers lost replies and stale progress. The native fixture checks actual slot positions and independently compares source and mirror data across crashes, interrupted spill, interleaved commits, rollback, key changes and truncate.

## Execution record

Build the worker with [the experiment Dockerfile](../../experiments/wal_direct/Dockerfile) and feature `wal-direct-prototype`. The local lab used pg_lake `8180647d4535fdb1ed223f92f301ba6094a8ec3e` with crash hooks and refreshed extension SQL from deploy/local/Dockerfile.sql. Worker revisions were `3eab0e4` (same Rust as `2051e5d`) and `f875357`. The source field in the manifest identifies the harness checkout. Some fixture edits were present before their commits. Select the corresponding PUSH image references from the manifest and run each Make target individually.

| Make target | Baseline checks passed | Repaired checks passed |
|---|---:|---:|
| local-iceberg-wal-direct-test | 52 | 52 |
| local-iceberg-wal-direct-streaming-test | 49 | 49 |
| local-iceberg-wal-direct-contract-test | 61/62 | 62/62 twice |
| local-iceberg-wal-direct-coalescing-test | — | 52 |
| local-iceberg-wal-direct-snapshot-test | — | 30 |
| local-iceberg-wal-direct-outages-test | — | 27 |
| local-iceberg-wal-direct-retry-test | — | 53 |
| local-iceberg-recovery-test | — | 15 |
| local-iceberg-logical-regression-test | — | 54 |

Journal logical regressions used a separate source from deploy/qualification/Dockerfile.source and a local destination wrapper adding the qualification initialization SQL, pgduck scripts and uninstaller to the repaired image. Both storage services used cached pinned upstream images. The historical qualification storage builds were unavailable. Repository checks and `cargo test --workspace --all-features --locked` passed with two environment-dependent TLS and PostgreSQL tests ignored.

Earlier attempts exposed stale extension SQL, an overly strict slot equality check after crash recovery (feedback can rewind), a colliding fixture key, a missing logical source image and two outage runs missing the prelock import. The final outage run verified explicit rebuild and resumed publication. Fixture integration in `8b60b10` also retains the checked-out vendor revision in provenance.

## Ownership model

The [transactional SQL model](../../tests/direct_management/ownership.sql) at `38a0946` passed on isolated PostgreSQL 18.7 and rolled back. It exercises independent subscriptions, exclusive ownership, stale generation rejection and journal preservation. The [proposed design](../design/direct-publication.md#proposed-managed-direct-ownership-n4) keeps writer identity and generation bound to progress. Review the writer interface before N9. Concurrent takeover, launcher integration and upgrade remain untested. See the [delivery checklist](../roadmap/native-direct.md) and [performance investigation](../performance/wal-direct-late-catalog.md).
