# Fresh managed direct qualification on 53a21f7

The signed Linux ARM64 archive comes from clean revision `53a21f76b94795ffa92c2ae159c9b15ed4ce07eb` and was installed on PostgreSQL 18.6 with pg_lake `8180647d4535fdb1ed223f92f301ba6094a8ec3e` and the `lake-replication-local-catalog-v2` prerequisite. The archive contains both publication modes, six worker binaries and a single fresh extension install script. Development upgrade scripts are absent from the archive. The numbered SQL inputs still generate the fresh schema. Archive and installed payload hashes, image identities and raw result digests are in the [local evidence](../evidence/2026-12-20-native-direct-default-53a21f7.json).

## Installed correctness and recovery

The fresh native lifecycle selects direct when the mode is omitted. It checks populated bootstrap, ordered CDC, publication identity, stop and resume, worker replacement and durable parking after a startup failure. Ordered and grouped reader smokes use a new login with the documented reader settings. Grouped commit-before-feedback recovery, both history-loss rebuilds, oversized transaction recovery and retry exhaustion across PostgreSQL restart passed. The nine focused fixtures recorded 213 passing assertions. The five installed resource fixtures recorded another 76 passing assertions for aggregate CDC admission, snapshot admission, concurrent pressure, cluster WAL observations and target and credential isolation. The remote journaled regression passed 56 assertions, covering fresh install and logical restore of journal control state, populated initial copy, schema changes, outage recovery, source-slot cleanup and uninstall.

Offline validation passed `make check`, formatting and 87 Rust tests. Two Rust tests were ignored. The first signed startup test and the earlier dirty-archive reader preflight remain in the evidence.

## Reader cutover and rollback rehearsal

The [installed rehearsal](../../tests/local_iceberg/managed_pilot_rehearsal.py) passed 35 assertions against the same archive from a separate fixture worktree. Both populated mirrors matched the source and reached the same durable boundary before switching fresh read-only sessions to journaled publication. Existing sessions kept their previous route. While direct was stopped, its slot retained the restart and feedback positions and the journaled reader saw the next source transaction. Direct caught up to the same second boundary before a fresh reader returned to it. Dropping each subscription released its slot and ownership records and preserved both readable mirrors. Private project cleanup succeeded. The rehearsal covers quiet-boundary routing through the login's search path. Connection pool and deployment routing still need a pilot rehearsal.

## Ordered one-hour gate

**Failed the 90-second durable-feedback drain.** The source completed 28,800 mixed transactions at 8/s. The fixture kept one CPU per service, 512 MiB for PostgreSQL, 2 GiB for pgduck, a 1536 MB engine query limit, zero swap, 20-second native maintenance, a five-second authenticated reader cadence and the installed one-second and 32-commit publication bounds.

| Metric | Observed |
| --- | ---: |
| Source commits | 28,800 |
| Published at the last frontier observation | 24,607 |
| Unpublished at that observation | 4,193 |
| Maximum sampled backlog | 4,781 |
| Last receipt, replay floor and confirmed flush | 0/79324858 |
| Peak sampled retained WAL distance | 675,487,568 bytes |
| Retained WAL distance in the post-timeout diagnostic | 690,151,456 bytes |
| Consistent reader statements | 726 |
| Reader median / maximum | 77.92 / 398.43 ms |
| Deadlock retries / maximum per publication | 173 / 2 |
| Logged maintenance completions | 222 |
| Sampled PostgreSQL and pgduck OOM kills | 0 |

All 1,880 frontier samples showed feedback at or below durable publication progress. At the last observation the three LSNs agreed at the published boundary and the slot still retained history at failure. The deadline stopped the run before final source and mirror row verification. Both source heaps contained 86,402 rows in the failure diagnostic. Cleanup exited successfully. CPU observations cover an incomplete publication workload.

Published throughput averaged about 7.41, 6.64, 7.18, 5.73, 5.46 and 7.78 transactions/s across the successive sampled ten-minute intervals. Maintenance and deadlock retries occurred alongside the backlog. The run does not isolate the time spent waiting for table locks from work spent processing growing file metadata. The previous [grouped one-hour run](native-m3-58523e2.md#one-hour-managed-reader-qualification) completed on a different signed archive with a 1.07-second drain. Both strategies passed their shorter same-archive smokes. The grouped capacity observation remains specific to its tested eligible table shape.

### Fixed-batch ordered diagnostic

The [private replay](../../experiments/wal_direct/managed_replay/README.md) used the same installed archive with an instrumented child of the ordered-hour runtime. Each measured publication processed 32 original commits. Both matched pairs began with 1,024 current files across the mirrors. The early idle batch began with 128. Six accepted arms passed 188 assertions, matched exact rows, drained through durable feedback and cleaned up. [Local evidence](../evidence/2026-12-20-managed-ordered-replay.json)

| Arm | Publishing backend CPU (s) | Locking catalog CPU (s) | Returned catalog entries | Class-101 acquisition elapsed (s) |
| --- | ---: | ---: | ---: | ---: |
| Early idle | 0.485 | 0.085 | 12,352 | 0.00031 |
| Aged idle, first order | 1.041 | 0.563 | 69,696 | 0.00030 |
| Aged overlap, first order | 0.766 | 0.307 | 36,992 | 0.08951 |
| Aged overlap, reverse order | 0.779 | 0.312 | 36,992 | 0.08709 |
| Aged idle, reverse order | 1.053 | 0.564 | 69,696 | 0.00033 |

The 128 locking loads per batch stayed constant. The aged idle loads returned more entries and consumed about 6.6 times the early idle catalog CPU. Both overlap arms sampled the publisher waiting on the compaction backend. Compaction reduced subsequent catalog work on that table, so the overlap times include the cost of waiting and the benefit of fewer files. The first reverse overlap attempt passed exact rows and durable feedback and missed the required blocker sample. It remains a failed diagnostic arm. No accepted arm logged a deadlock retry. The single counters-off aged idle control used 1.034 seconds of backend CPU and 2.709 seconds elapsed. The two counters-on aged idle runs used 1.041–1.053 seconds of CPU and 2.821–2.837 seconds elapsed. This control bounds the observed difference for these runs. It does not estimate instrumentation overhead for the full hour.

The [private managed statistics projection](../../experiments/wal_direct/managed_selective_stats/README.md) passed both execution orders at 1,024 starting files and 32 original commits per measured batch. All four arms matched final rows and durable feedback, preserved the class-101 and unrelated file-row locks and passed 160 assertions. The same-image comparison retained all 128 locking catalog loads and 69,696 returned catalog entries per arm. An eligible scratch scan returned eight statistics join rows with projection, versus 16 in the control. Fallbacks kept their original rows. [Local evidence](../evidence/2026-12-20-managed-ordered-selective-stats.json)

| Execution order | Locking catalog CPU control → projection (s) | Publisher CPU control → projection (s) | Wall control → projection (s) |
| --- | ---: | ---: | ---: |
| Off then on | 0.567 → 0.421 | 1.049 → 0.886 | 2.902 → 2.561 |
| On then off | 0.547 → 0.428 | 1.011 → 0.919 | 2.732 → 2.714 |

Catalog CPU fell 22–26% and publisher CPU fell 9–16%. Wall time improved by 0.018 seconds in the reverse pair. The replay held maintenance idle for the measured batch. It leaves throughput with concurrent readers and compaction open. The next comparison should use an uninstrumented runtime under the original caps and measure backlog and durable drain with maintenance active. Capacity at 8/s remains open for the ordered default. A same-archive grouped hour can qualify the explicitly selected grouped pilot shape independently.

## Follow-up feature validation

Six separate PostgreSQL 18.6 fixtures passed against disposable databases. They checked exact source-guard identity in copy admission, reuse of the original export after copier death, durable chunk recovery from a fresh connection, and the decoded transaction-end boundary for a future schema change. The snapshot-keeper experiment retained the original exporter and guard across copier replacement and blocked subsequent staging after losing the export, guard or generation. PostgreSQL reports a lost export as SQLSTATE 42704. The first test expected 22023 and its failed run is retained.

The [private activation fixture](../../tests/direct_management/native_snapshot_activation.py) compared the finished chunk chain with an independent read of the original snapshot. It rejected an early terminal chunk, a changed boundary and altered row contents. On abort, a separate reader saw neither the heap mirror nor the receipt. A fresh connection resolved a modeled lost commit response from the single durable receipt and verified exact rows and an unchanged retained slot. The fixture bounds its exact source witness to 32 rows and 16 KiB. Authenticated managed admission, scalable coverage verification, private Iceberg object cleanup, atomic Iceberg activation with CDC handoff and an operator schema-change API remain open.

The [local Iceberg activation fixture](../../tests/direct_management/native_snapshot_iceberg_activation.py) passed on the installed signed archive. An aborted activation kept the staged relation in its private schema. A committed activation made the same relation OID readable in the reserved target schema and bound ownership in the transaction that wrote the private receipt. Readers observed the original snapshot after source edits, and the stopped slot retained its restart and flush positions. A separate abandoned target was removed from the Iceberg catalog. The first run reached committed activation and failed the receipt assertion because JSON rendered the OID as text. The corrected fixture casts it to a bigint for comparison. The private receipt does not start CDC. [Local evidence](../evidence/2026-12-20-native-snapshot-iceberg-activation.json)
