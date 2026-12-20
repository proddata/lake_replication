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

The next ordered diagnostic replays the same 32-commit mixed batch at matched mirror age, with maintenance idle and with controlled compaction overlap. Record file-catalog CPU and the publisher's class-101 waits and retry time. Keep the full reader gate for validating any eventual change. A same-archive grouped hour can qualify the explicitly selected grouped pilot shape independently. Capacity at 8/s remains open for the ordered default.

## Follow-up feature validation

Six separate PostgreSQL 18.6 fixtures passed against disposable databases. They checked exact source-guard identity in copy admission, reuse of the original export after copier death, durable chunk recovery from a fresh connection, and the decoded transaction-end boundary for a future schema change. The snapshot-keeper experiment retained the original exporter and guard across copier replacement and blocked subsequent staging after losing the export, guard or generation. PostgreSQL reports a lost export as SQLSTATE 42704. The first test expected 22023 and its failed run is retained.

The [private activation fixture](../../tests/direct_management/native_snapshot_activation.py) compared the finished chunk chain with an independent read of the original snapshot. It rejected an early terminal chunk, a changed boundary and altered row contents. On abort, a separate reader saw neither the heap mirror nor the receipt. A fresh connection resolved a modeled lost commit response from the single durable receipt and verified exact rows and an unchanged retained slot. The fixture bounds its exact source witness to 32 rows and 16 KiB. Authenticated managed admission, scalable coverage verification, private Iceberg object cleanup, atomic Iceberg activation with CDC handoff and an operator schema-change API remain open.
