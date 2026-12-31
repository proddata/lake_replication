# Qualification and release reports

These reports cover specific candidates and configurations. The [release gates](../roadmap/release.md) own the current release decision.

- [Integrated stock and patched development checks](stock-development.md).
- [Active schema changes during a storage outage](schema-outage.md).
- [Local publication lifecycle on stock pg_lake](stock-pg-lake.md).
- [Managed resource limits and hosted headroom](managed-resources.md).
- [Concurrent nullable appends and storage failure](schema-contention.md).
- [Standalone crash and recovery matrix](managed-recovery.md).
- [Interleaved streams and nullable appends](schema-interleaved.md).
- [Retained readers during snapshot expiry and file deletion](stock-expiry.md).
- [Cross-table readers on stock pg_lake](stock-reader.md).
- [Managed PostgreSQL ownership and grants](managed-ownership.md).
- [M4 development integration and remaining boundaries](m4-development.md).
- [Installable ordered projection and pilot qualification on 36a4e99](native-ordered-projection-36a4e99.md).
- [Managed snapshot exporter binding and installed regressions on 829bffc](native-snapshot-exporter-829bffc.md).
- [Fresh managed direct installed matrix and ordered one-hour gate on 53a21f7](native-direct-default-53a21f7.md).
- [Managed native M3 admission and recovery on b5da589](native-m3-b5da589.md).
- [Managed native M3 integration and one-hour reader qualification](native-m3-58523e2.md).
- [Managed native M1 qualification on a4fc1d5](native-m1-a4fc1d5.md).
- [Native direct lifecycle and consolidation follow-up](native-direct-followup.md).
- [Native direct Wave 2 bootstrap, readers and batch capacity](native-direct-wave2.md).
- [Native direct Wave 1 recovery and regression results](native-direct-wave1.md).
- [Polaris alternating writers lose an external append](polaris-alternating-writers.md).
- [Exact candidate native qualification: 8154ccf](beta5-8154ccf-native-qualification.md).
- [v0.1.0-beta.5 release notes — draft](beta5-release-notes.md).
- [Direct snapshot bootstrap for existing tables](wal-direct-snapshot.md).
- [Streamed direct publication and recovery](wal-direct-streaming.md).
- [Direct publication deadlock recovery](wal-direct-deadlock-recovery.md).
- [Merged update-filter candidate: native qualification](beta5-d5e05d2-native-qualification.md).
- [Supported-runtime native qualification](beta5-native-runtime-qualification.md).
- [Ten-minute packaged soak validation](beta5-short-soak.md).
- [Checkpoint, staging and initial-copy migration candidate](checkpoint-chunk-migration-results.md).
- [Beta.5 dependency security review](dependency-security-review.md).
- [Source-pinned qualification storage fixtures](qualification-storage-fixtures.md).
- [Local security qualification refresh — 2026-11-12](security-qualification-refresh.md).
- [Source-slot cleanup retry](source-slot-cleanup-results.md).
- [Packaged update-key filter](update-key-filter-integration.md).

[Documentation home](../README.md).
