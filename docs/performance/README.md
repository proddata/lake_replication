# Performance and sizing

Reports describe the exact workload/runtime tested. Passing short tests do not establish production capacity; failed configurations and maintenance costs are part of the result. For the latest direct work, start with the same-runtime reader/load qualification, then follow selective statistics, its native CPU profile, native lock coordination and earlier baselines.

- [Stock and ordered projection runtimes under short mixed load](stock-runtime.md).
- [Installed managed ordered and grouped baseline](managed-grouped-baseline.md).
- [Managed application latency comparison](managed-application-latency.md).
- [Fifteen-minute ordered projection comparison with concurrent readers](../qualification/native-snapshot-exporter-829bffc.md#fifteen-minute-ordered-projection-comparison).
- [Grouped WAL publication on seeded mirrors](wal-direct-grouped.md).
- [Late-run catalog investigation and matched controls](wal-direct-late-catalog.md).
- [Same-runtime repetitions and concurrent-reader soak](wal-direct-selective-repeat.md).
- [Load only statistics needed by mutation filters](wal-direct-selective-stats.md).
- [Native CPU and elapsed-time profile](wal-direct-native-stages.md).
- [Acquiring native table locks before direct publication](wal-direct-prelock.md).
- [Sustained direct publication with native maintenance](wal-direct-sustained-maintenance.md).
- [Direct publication slowdown: file metadata and maintenance](wal-direct-publication-profile.md).
- [Direct publication load and memory sizing](wal-direct-sizing.md).
- [Same-instance mirroring versus remote logical pull](local-pull-comparison.md).
- [Coalescing windows between publications](local-coalescing-windows.md).
- [Ordered DELETE key-filter optimization](local-delete-filter.md).
- [Convert wide UPDATE rows once](local-update-conversion.md).
- [Direct publication with bounded coalescing](wal-direct-coalescing.md).
- [WAL-backed direct publication: first performance comparison](wal-direct-performance.md).

[Documentation home](../README.md).
