# Managed snapshot exporter binding on 829bffc

The bounded initial copy now reserves an attempt for its authenticated generation, copy backend, exact source guard transaction and live logical exporter. Admission assigns the temporary slot name. Bootstrap checks that the named exporter still owns that slot at the claimed export LSN before and after copying. Cutover and reservation release share a transaction. The persistent slot remains controller-owned, and a missing slot fails closed. The managed copier imports the snapshot name it receives from the exporter. The catalog checks cannot independently attest which snapshot a separate process imported.

## Installed matrix

Clean signed revisions 71c6a58 and 829bffc each built a fresh Linux ARM64 bundle with one extension installation script. The two archives' installed payload directories matched byte for byte. Between the revisions only the two snapshot budget fixture files changed. The runtime used PostgreSQL 18.6 and pg_lake 8180647d4535fdb1ed223f92f301ba6094a8ec3e with the local catalog prerequisite. Seventeen installed fixtures passed 411 recorded assertions. The [local evidence](../evidence/2026-12-20-managed-snapshot-exporter.json) records archive and installed binary hashes, runtime identities, fixture outcomes and raw evidence digests.

| Installed scope | Revision | Result |
| --- | --- | --- |
| Fresh native lifecycle, ordered publication and grouped commit-before-feedback recovery | 71c6a58 | Passed |
| Missing and invalidated history, explicit rebuild and oversized transaction | 71c6a58 | Passed |
| Short outage, prolonged outage with parked retries, explicit recovery | 71c6a58 | Passed |
| Aggregate CDC admission, concurrent pressure, WAL retention and credential/target isolation | 71c6a58 | Passed |
| Explicit remote journaled mode, fresh logical restore and interrupted journal initial copy | 71c6a58 | Passed |
| Managed snapshot admission, lost exporter and fresh bootstrap retry | 829bffc | Passed |
| Ordered and grouped reader smokes and cutover and rollback rehearsal | 829bffc | Passed |

The first exporter-loss fixture created the competing subscription after the first export. That registration updated the shared source row. PostgreSQL returned SQLSTATE 40001 at the existing worker identity fence before the specific exporter check. The corrected fixture registers the stopped competitor before the first export and then enables it under the same concurrency limit. The initializer rejected the terminated exporter with SQLSTATE 55000. The attempt left no mirror or receipt, kept confirmed flush fixed, and released capacity for the competitor. The original subscription then bootstrapped and both reached exact rows and durable feedback.

The production worker can still retry a copy after a concurrent source metadata update. The corrected fixture isolates exporter loss from that existing serialization behavior.

Three initial reader preflights stopped at their source-identity checks after the integration checkout advanced. The reruns used a fixed checkout and matching archive. The ordered smoke drained in 2.25 seconds and grouped drained in 0.75 seconds. Each completed eight consistent reader statements. The cutover rehearsal checked both quiet-boundary switches, exact rows, WAL positions and slot cleanup through authenticated fresh sessions. The actual application pool remains to be rehearsed.

The [pooled reader fixture](../../tests/local_iceberg/managed_pooled_reader_rehearsal.py) passed 64 assertions on 829bffc. It kept two real PostgreSQL backends in a test-local pool and verified that a role-default change left the old route and prepared statements in place until both sessions were recycled. Fresh sessions resolved both mirror tables correctly after cutover and rollback. The first run completed its SQL checks and failed to serialize sets of backend identities in its evidence. The corrected harness records sorted identity lists. External pooler configuration and deployment routing still require rehearsal.

Offline validation passed formatting, 87 Rust tests with two ignored, make check and Python compilation. The first sandboxed make check lacked socket access and the rerun passed with local socket access enabled.

## Private experiments

The independent PostgreSQL [copier replacement fixture](../../tests/direct_management/README.md#authenticated-copier-replacement) passed. A replacement non-superuser backend resumed from the durable chunk boundary while the original keeper stayed live. The former backend, another session with the same login and stale attachment epochs were rejected. The [Iceberg activation fixture](../../tests/direct_management/README.md#atomic-activation-of-a-bounded-local-iceberg-copy) separately verified rollback visibility and same-OID publication with a private receipt. Managed resumable copy still requires scalable coverage validation, a production activation receipt and a CDC handoff.

The [bounded page fixture](../../tests/direct_management/README.md#bounded-verification-of-staged-rows) passed on disposable PostgreSQL 18.6. It rejected missing and extra rows, equal-count key substitutions and changed values while comparing two pages at a time against the original exported snapshot. Retained slot positions stayed fixed. Scaling this verification to staged Iceberg data remains part of the managed copy design.

The [keeper admission fixture](../../tests/direct_management/README.md#keeper-owned-admission-and-reconciliation) passed on disposable PostgreSQL 18.6 for exporter loss and generation change. Killing the copier preserved its keeper's reservation and exact chunk progress. Reconciliation kept the capacity charged until the private heap staging cleanup committed. The first run reached the temporary PostgreSQL initialization server. The corrected runner waits for the final process before creating the test database.

The [private Iceberg handoff](../../tests/direct_management/README.md#atomic-activation-of-a-bounded-local-iceberg-copy) used the installed 829bffc worker and a fixture-only administrator bridge. The staged target, mapping, ownership and real native receipt became visible together. The receipt started at 0/24C6648 with zero CDC commits while the inactive slot retained confirmed flush at 0/24A3AF0. Normal ENABLE replayed two retained commits and one subsequent commit, with exact final rows and receipt, replay floor and confirmed flush converging at 0/2565450. The bridge is a bounded fixture. The packaged resumable activation and physical object cleanup are still open. [Local copy evidence](../evidence/2026-12-20-native-snapshot-iceberg-activation.json)

The private uninstrumented [ordered projection](../../experiments/wal_direct/managed_selective_stats/UNINSTRUMENTED.md) built and passed two 320-transaction smokes on the signed 829bffc archive. With the option off and on, the observed drain was 3.99 and 2.56 seconds and the reader completed nine and eight consistent queries. These preflights exercised both settings. The sustained comparison and the original one-hour ordered capacity gate have separate acceptance conditions.

## Fifteen-minute ordered projection comparison

Both arms offered 7,200 mixed transactions at 8/s from fresh volumes. They used the same signed archive, private uninstrumented runtime, authenticated reader, original publication bounds and resource caps, and 20-second native maintenance. The control ran first. Both arms passed 45 assertions with exact source and mirror rows, identical final row hashes, consistent readers, durable feedback and zero OOM kills. All 905 frontier samples showed feedback within published progress. [Retained evidence](../evidence/2026-12-20-managed-snapshot-exporter.json)

| Metric | Projection off | Projection on |
| --- | ---: | ---: |
| Source commits | 7,200 | 7,200 |
| Combined PostgreSQL and pgduck CPU (s) | 779.44 | 562.44 |
| Application latency p50 / p95 / p99 / max (ms) | 1.25 / 3.78 / 5.98 / 101.73 | 1.42 / 4.13 / 5.82 / 102.94 |
| Observed publication lag p50 / p95 (s) | 32.70 / 42.85 | 4.18 / 6.20 |
| Durable drain (s) | 32.00 | 3.22 |
| Maximum sampled backlog (commits) | 373 | 50 |
| Peak retained WAL distance (MiB) | 72.52 | 33.48 |
| Deadlock retries | 44 | 0 |
| Logged maintenance completions | 70 | 84 |
| Consistent reader statements | 184 | 179 |
| Final active files across both mirrors | 609 | 332 |
| Peak sampled PostgreSQL / pgduck PSS (MiB) | 163.10 / 540.72 | 153.62 / 609.16 |

The reverse pair passed the same 45 assertions per arm. It returned the same final row hashes as the first pair. The 800 additional frontier samples showed feedback within published progress.

| Metric | Reverse projection off | Reverse projection on |
| --- | ---: | ---: |
| Combined PostgreSQL and pgduck CPU (s) | 683.83 | 581.67 |
| Application latency p50 / p99 (ms) | 1.25 / 5.68 | 1.42 / 6.36 |
| Durable drain (s) | 3.88 | 2.93 |
| Maximum sampled backlog (commits) | 98 | 101 |
| Deadlock retries | 38 | 5 |
| Logged maintenance completions | 72 | 82 |
| Consistent reader statements | 179 | 179 |

Combined CPU fell 14.9–27.8% across the two orders and client median rose about 0.17 ms in both. The projection improved drain in both orders. Peak backlog improved in the first pair and rose by three commits in the reverse pair. Storage layout and maintenance activity differed across the arms, and the reverse pair still observed five deadlock retries with projection.

## One-hour ordered reader gate on the private runtime

The installed signed 829bffc archive and the private uninstrumented projection image passed all 45 assertions. The gate used the original 28,800 mixed commits at 8/s, a five-second authenticated reader cadence, 20-second maintenance, one CPU per service, 512 MiB for PostgreSQL, 2 GiB for pgduck, a 1536 MB engine query limit, zero swap and the unchanged 90-second durable-feedback deadline. [Source and runtime evidence](../evidence/2026-12-20-managed-snapshot-exporter.json)

| Metric | Observed |
| --- | ---: |
| Original commits published exactly once | 28,800 |
| Durable-feedback drain (s) | 4.79 |
| Maximum sampled backlog (commits) | 166 |
| Consistent reader statements | 712 |
| Unsafe feedback observations / frontier samples | 0 / 1,563 |
| Peak retained WAL distance (MiB) | 52.07 |
| Deadlock retries / maximum per publication | 85 / 2 |
| Logged maintenance completions | 282 |
| Combined PostgreSQL and pgduck CPU (s) | 2,769.54 |
| Application latency p50 / p95 / p99 / max (ms) | 1.36 / 4.09 / 6.63 / 122.39 |
| Reader median / maximum (ms) | 54.79 / 319.06 |
| Sampled OOM kills | 0 |

Both mirrors matched the final source rows. The receipt, replay floor and confirmed flush converged at 0/A31D9980. The private Compose project cleaned up successfully. The passing image replaced only the pg_lake table library, and the fixture selected projection on for its publisher login. The archive's packaged prerequisite retains the original implementation. The packaged-runtime hour still has its preserved drain failure. An installable prerequisite candidate needs a separate review and full installed verification before the pilot selects it. [Prior ordered gate](native-direct-default-53a21f7.md#ordered-one-hour-gate)
