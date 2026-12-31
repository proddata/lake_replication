# Managed standalone recovery matrix

This matrix covers a fresh PostgreSQL 18 installation that mirrors ordinary
application tables into local-catalog pg_lake Iceberg tables in the same
database. Native direct is selected by omitting the publication mode. The
journaled subscription explicitly selects `lake_publication_mode='journaled'`.
The reference archive is the Linux ARM64 beta.5 development build from
`75ef217f6940b5dddb11861e41277855542b64a9-dirty`, with SHA-256
`e9935874df0dceb2ee5e57825de111952ac5304fdc037eb217315982db311b16`.
Its local runtime is PostgreSQL 18.6 and pg_lake
`8180647d4535fdb1ed223f92f301ba6094a8ec3e`, with the ordered-projection
prerequisite installed and MinIO on a separate local volume. The reference
archive records development behavior. A frozen candidate needs its own runs
and retained artifacts. [Reference archive and runtime identities](../evidence/2026-12-31-m4-admission-and-wal.json)

## Recovery criteria

- For native direct, record the durable publication receipt, replay floor,
  and actual slot `confirmed_flush_lsn`. Before a publication commits, the
  receipt and feedback must remain at their earlier boundaries. Native
  feedback may advance through the durable replay floor, which can trail
  published progress when administrator-configured streaming has an earlier
  open transaction. After recovery, replay must account for each source
  transaction once and both source and mirror must agree. [Publication contracts](../design/direct-publication.md)
- For journaled publication, record durable staging and publication separately.
  Source slot feedback can be ahead of publication once the corresponding
  transaction and changes have reached durable staging. Confirm the original
  journal transaction still publishes after interruption, then check all
  positions and exact mirror contents. `acknowledged_lsn` records feedback sent
  from the receiver. Read the actual slot as well. [Receiver sequencing](../../worker/src/main.rs) · [Split checkpoints](../../migrations/0026_split_checkpoints.sql)
- Both paths require intact application data, PostgreSQL WAL and matching
  Iceberg objects. Feedback describes decoded WAL progress. Application client
  commit durability depends on the application's PostgreSQL settings and
  persistent storage. Tests allow a slot to rewind during PostgreSQL crash
  recovery, provided replay keeps committed effects unique. [Native crash-boundary checks](native-direct-wave1.md#recovery-finding) · [Backup and recovery procedure](../guides/upgrade-and-rollback.md)

## Failure cases

“Earlier build” means that the linked fixture passed with the exact inputs
listed in its report and has to be repeated on a frozen candidate. A
coexistence check exercises ordinary journaled publication on a native fault
run. Dedicated journaled fault coverage is called out separately.

| Failure or transition | Native direct | Explicit local journaled | Retained evidence |
| --- | --- | --- | --- |
| Child or connection loss after bootstrap | Reference archive replaced the killed capture child, returned to exact rows and caught feedback up to the replay floor. | Reference archive continued journaled publication alongside the native child replacement. An earlier local journaled fixture terminated its own WAL sender, reconnected to the original slot and verified exact rows. | [Reference operations run](../evidence/2026-12-31-m4-admission-and-wal.json) · [Local journaled recovery](../evidence/2026-11-15-local-runtime-qualification.json) |
| Interrupted bootstrap | Earlier installed managed runs replaced a copier under the original exporter or a supervisor and initializer during activation. The latter left no target or receipt visible, preserved slot feedback, then activated exact rows and resumed CDC. | Earlier local journaled run killed the supervisor after partial staging with concurrent source writes, verified both Iceberg tables without duplicates, and retained one slot. | [Native supervisor and copy checks](m4-development.md#supervisor-recovery-and-varied-input) · [Local journaled recovery](../evidence/2026-11-15-local-runtime-qualification.json) |
| Abrupt PostgreSQL crash after Iceberg writes and before publication commit | Reference archive retained the old receipt and feedback. After real crash recovery the interrupted source transaction published once and feedback reached it. | The same source transaction had durable staging and confirmed slot feedback before the crash. After restart the original journal transaction ID published and all positions converged. | [Combined PostgreSQL crash](#combined-postgresql-crash) |
| Publication committed, reply or feedback lost | The reference archive passed ordered publication exit after commit and before feedback. Replacement read the durable receipt, reached exact rows and caught feedback up. Earlier installed tests cover grouped publication and private crash-hook experiments cover streamed boundaries. | Earlier journaled crash-hook runs exercised final publication recovery. The [rebuilt archive](#journal-durability-and-receiver-feedback) recovered the durable journal transaction across both sides of source feedback. | [Ordered publication exit](#ordered-publication-exit-before-feedback) · [Installed grouped recovery](native-ordered-projection-36a4e99.md#installed-matrix) · [Private recovery checks](native-direct-wave1.md#recovery-finding) · [Local journaled runtime](../evidence/2026-11-15-local-runtime-qualification.json) |
| Object-store outage within backlog limits | Earlier 38-check installed run observed 320 rows committed locally while receipt and feedback stayed fixed. After storage returned, the same generation drained and exact rows matched. An earlier clean candidate also parked after retry exhaustion across PostgreSQL restart and recovered after explicit disable/enable. | Earlier local outage run bounded committed staging by transaction and byte limits, then recovered exact rows in both mirrors when storage returned. | [Development outage](m4-development.md) · [Installed retry exhaustion](native-direct-default-53a21f7.md#installed-correctness-and-recovery) · [Local journaled outage](../evidence/2026-11-15-local-runtime-qualification.json) |
| Slot missing or invalidated | Earlier packaged tests verified terminal `resync_required` across restart with unchanged receipt and mirror. Explicit rebuild created a new mirror from a fresh consistent snapshot and subsequent CDC while preserving the original. | Earlier local test verified a bounded retention overrun, a critical source error, fixed checkpoints, continued application commits and explicit snapshot rebuild. | [Native slot-loss and rebuild](native-m1-a4fc1d5.md) · [Local journaled WAL retention](../evidence/2026-11-15-local-wal-retention.json) |
| Admission or filesystem limit | Earlier installed native tests refused oversized work without advancing feedback, recovered a viable slot when the admitted budget was sufficient, and separately verified configured spill replay and cleanup. Configured streaming is outside the default profile. | Earlier local WAL and PGDATA ENOSPC fixtures freed space, recovered committed heaps and verified exact mirrors and continued writes. | [Native admission and outage](native-direct-default-53a21f7.md#installed-correctness-and-recovery) · [Configured spill](m4-development.md#supervised-streaming-recovery) · [WAL ENOSPC](../evidence/2026-11-15-local-wal-enospc.json) · [PGDATA ENOSPC](../evidence/2026-11-15-local-pgdata-enospc.json) |
| Coordinated cold restore | Earlier 52-check installed run preserved both subscriptions' identities, slots, checkpoints and mirror objects after copying stopped PostgreSQL and MinIO volumes to a fresh Compose project. It rejected an older object store before startup, then replayed a pending commit and published new writes. | Same run also checks the journaled initial copy, transaction and batch state, full checkpoint and exact mirror contents. | [Cold restore](m4-development.md#coordinated-cold-restore) · [Restore fixture](../../tests/local_iceberg/managed_cold_restore.py) |

The slot-loss case recovers the current table contents from the authoritative
application heaps. A fresh snapshot cannot recover the sequence of commits
that fell out of retained WAL. The cold-restore case rehearses copies on one
host with a trusted pairing manifest. Online backup, PITR, independent backup
storage, loss of the host or object prefix, disk or power failure and automatic
failover lie outside this matrix. Use the documented WAL and journal limits
when sizing the deployment. [Native pressure and recovery](../guides/native-pressure.md#respond-to-pressure) · [Journaled retention and outages](../guides/local-iceberg.md#when-local-wal-history-is-lost) · [Coordinated backup procedure](../guides/upgrade-and-rollback.md)

## Combined PostgreSQL crash

The installed fixture held both publications in deferred triggers after Iceberg
writes and before their commit. In a fresh session, the newly mirrored rows
were absent. The journal receiver separately advanced its staging and real slot
feedback through the source commit. The fixture sent `SIGKILL` to the PostgreSQL
container and started that same container. PostgreSQL reported crash recovery
and returned with the same cluster identity and a new postmaster. The two
publications then completed. Source and mirror equality in both directions and
another round of writes passed. [Installed crash fixture](../../tests/local_iceberg/managed_commit_crash.py)

| Observation | Native receipt, replay floor and slot feedback | Journal published | Journal staged, acknowledgement and slot feedback |
| --- | --- | --- | --- |
| Drained before the fault | `0/26A0518` | `0/26A5480` | `0/26A5480` |
| At both pre-commit barriers | `0/26A0518` | `0/26A5480` | `0/26AD370` |
| Drained after crash recovery | `0/26AD370` | `0/26AD370` | `0/26AD370` |

All 31 checks passed and project cleanup exited zero. Native original commits
and publications each moved from three to four. The journal retained the
original transaction ID and marked it published. The archive and runtime match
the reference identities above. The fixture recorded the following local-only
provenance. Retain the raw results with the frozen candidate before release.

| Item | Identity |
| --- | --- |
| Raw project under `.qualification/` | `lake-push-probe-20261231-104742-c79d8ec8` |
| `results.json` SHA-256 | `4901fd8121be8890b3c718bab965ab498dfaa39837fe5cbaa41712a1df373b8d` |
| `containers.log` SHA-256 | `deb08d79803e0d3a733efa570890eecf3fa1d40f89e27ae72a201238124b108b` |
| Fixture SHA-256 | `7c26bdc8192d168e79ed0d3ca6650988df7f4f062fa36a63300eceeb0ed28175` |

For another disposable run, set `LAKE_MANAGED_NATIVE_ARCHIVE`,
`PUSH_PG_LAKE_IMAGE`, `PUSH_STORAGE_IMAGE` and `PUSH_STORAGE_INIT_IMAGE`
to the intended archive and preloaded image identities. Run
`python3 tests/local_iceberg/managed_commit_crash.py` with the ordered-projection
prerequisite. The fixture creates, kills, restarts and cleans up a private
Compose project. Use its separately recorded scope for any candidate decision.

## Ordered publication exit before feedback

A separate run on the reference archive and image selected the ordered
strategy and enabled the worker's commit-before-feedback exit hook for one
process. Before replacement, the committed row was visible and the receipt
and replay floor were `0/2735BF8` while actual slot feedback was
`0/26C0F18`. The replacement caught feedback up to `0/2735BF8` with the
source commit count still seven. Native and journaled rows matched their
sources. All 12 checks passed and project cleanup exited zero. This run used
the installer default check on the same runtime image. The optional ordered
projection was not enabled for the worker. [Installed ordered fixture](../../tests/local_iceberg/managed_grouped.py)

| Item | Identity |
| --- | --- |
| Raw project under `.qualification/` | `lake-push-probe-20261231-104920-f13b7e88` |
| `results.json` SHA-256 | `d5450abf5010e4ab503cece2a8729483ee7d3451ae00f8ee44bbf945be8075d0` |
| `containers.log` SHA-256 | `0f88fc9eadc664261f674e48886ad136f43e646d767e8fd59962842b6cf7d257` |
| Fixture SHA-256 | `00173c4116cbaed158b51c0be060cf00aa38b3d139de0703c510409ca438b863` |

## Journal durability and receiver feedback

The original reference archive inherited the database commit setting for
journal sessions. With asynchronous commits a worker could have sent WAL
feedback before PostgreSQL had flushed local journal data. The rebuilt
archive `256a7fb3e992b10d8a3a85c7c32811e2bc028f5a447f6f19ca04a5695cedb874`
sets `synchronous_commit=on` in managed destination sessions only when the
inherited setting is `off`. It preserves other policies, including
`remote_apply`. [Connection setup](../../worker/src/managed.rs) ·
[Run identities and observations](../evidence/2026-12-31-managed-administration-and-recovery.json)

Run `make test-installed-commit-crash` with the disposable runtime described
above. The fixture checks that fresh sessions inherit `off`, keeps its own
application commits synchronous and rejects asynchronous worker commits
in deferred triggers on the journal ingress and both publication checkpoints.
Both publication transactions are blocked at commit when PostgreSQL is killed.

| Crash point | Journal staged | Actual slot feedback at crash | Result after restart |
| --- | --- | --- | --- |
| Receiver suspended before it could read the staging commit result | `0/26AD210` | `0/26A5320` | Original journal entry published at `0/26AD210`. The slot caught up while recorded `acknowledged_lsn` temporarily stayed at `0/26A5320`. The subsequent write converged all positions. |
| Receiver had acknowledged the staged journal entry | `0/26AD7F8` | `0/26AD7F8` | Original journal entry published and all positions converged at `0/26AD7F8`. |

The first attempt to pause the receiver failed when the test helper tried
to inspect an unrelated process. The corrected helper selects only children
of this subscription's supervisor. Each final run passed 33 checks and
cleaned up. Native publication advanced once from three to four commits in
each case, with matching feedback, receipt and replay floor. Exact mirror
contents and subsequent publication passed on both paths. During recovery,
inspect the actual slot and durable staging as well as the recorded
acknowledgement. A stale acknowledgement alone cannot establish data loss.

## Decision

The bounded standalone development matrix is complete for process and
database crashes with intact persistent storage. Repeat the matrix on a
single frozen candidate with the actual deployment settings. The coordinated
restore, reader and endurance gates remain in the [release plan](../roadmap/release.md).
