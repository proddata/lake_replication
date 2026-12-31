# Application resource protection for managed direct

P0-2 is closed for the extension. Hosted resource qualification remains open.
The scope reviewed here is a fresh standalone
PostgreSQL 18 application database with provider-supplied extension and worker
binaries, the ordered projection prerequisite, bounded bootstrap, and ordinary
ordered CDC. Resumable copy, managed streaming and grouped publication have
separate resource envelopes.

## Local evidence

| Risk | Observed result |
| --- | --- |
| Concurrent native work | The 31 December Linux ARM64 development archive `e9935874df0dceb2ee5e57825de111952ac5304fdc037eb217315982db311b16`, built from `75ef217f6940b5dddb11861e41277855542b64a9-dirty` for PostgreSQL 18.6, passed 68 shared-pressure assertions and 50 operations assertions. Subscription and CDC reservations rejected concurrent work while preserving the stopped subscription's slot and receipt. The WAL monitor identified the oldest shared retention range and reported a forced critical threshold. Both native streams recovered and the explicit journaled mirror continued publishing. The shared spill part of the fixture exercised opt-in streaming. [Archive and runtime identities](../evidence/2026-12-31-m4-admission-and-wal.json) |
| Bootstrap and remote storage | Earlier installed M4 checks refused snapshot work below the configured filesystem floor, preserved the retained slot and continued after pressure cleared. During a short storage outage the application committed 320 rows in five transactions while feedback stayed at the safe boundary. The same generation caught up after restoration. After actual slot invalidation, a fresh subscription rebuilt while the original mirror stayed readable. [Installed cases and provenance](m4-development.md) |
| Saturation and resource loss | A signed ARM64 ordered projection candidate drained the fixed one-hour workload with zero OOM kills. An earlier ordered runtime exceeded the same drain deadline. Separate historical disk fixtures induced actual WAL ENOSPC and observed PostgreSQL exit. Full PGDATA caused an application INSERT to abort. Freeing space recovered exact data and continued writes in both fixtures. [Ordered pilot](native-ordered-projection-36a4e99.md) · [WAL ENOSPC](../evidence/2026-11-15-local-wal-enospc.json) · [PGDATA ENOSPC](../evidence/2026-11-15-local-pgdata-enospc.json) |

The [31 December outage and slot-loss reruns](../evidence/2026-12-31-managed-administration-and-recovery.json)
used the same development archive as the shared-pressure run. All 38 outage
checks and 42 invalidation and rebuild checks passed. The monitor observed
critical pressure, the subscription caught up after object storage recovered,
and an invalidated slot required explicit rebuild with the old mirror retained.
These runs preceded the journal worker durability change.

The checked-in monitor matched the 31 December archive copy byte for byte.
All 24 monitor unit tests passed. The disposable PostgreSQL 18.6 status-view
fixture passed on Linux ARM64 image
`sha256:abc7eef7530112fb537c99e683a3e102e48c6ec4ac9f7dce49584c6e24f1549b`.
It tested an administrator login, a real logical slot, pressure reporting and
unchanged feedback. Its filesystem samples are fixtures. [Monitor tests](../../tests/qualification/test_native_monitor.py) · [PostgreSQL fixture](../../tests/direct_management/native_monitor.py)

## Slot retention advisory

The [packaged administrator check](../../deploy/install/managed-admin-check.sql)
reports a warning when PostgreSQL permits unlimited slot WAL retention.
It leaves the retention setting, replication slots and feedback untouched.
The operator and provider own cluster capacity, retention policy and disk
protection. The extension supplies admission limits, alerts and recovery
controls. See [operator guidance](../guides/native-pressure.md#slot-retention-and-provider-responsibilities).

The [installed results](../evidence/2026-12-31-slot-retention-advisory.json)
cover two fresh PostgreSQL 18.6 Linux ARM64 projects on the same archive.
Both ran with the stock control file and a provider-owned installation.

| Reproduction target | Slot limit | Advisory | Valid worker exit | Unmanaged worker exit |
| --- | --- | --- | --- | --- |
| `make test-installed-managed-admin` | Unlimited | Warning | 0 | 3 |
| `make test-installed-snapshot-selfservice` | 1 GiB | Absent | 0 | 3 |

All 42 installed checks passed. Both projects cleaned up successfully.
The isolated capacity fixture also checked the advisory with a live sender
and a temporary slot. No hosted configuration was changed.

## Hosted closure

Bounded bootstrap checks 100,000 rows and 64 MiB of snapshot input across a
publication. Configure aggregate copy estimates, copy concurrency and data and
WAL free-space floors before admission. For ordinary CDC, the maximum buffer
is 8 MiB per subscription and the transaction limit is 4,096 rows. Configure
aggregate subscription and CDC limits for the actual deployment. The byte
charges bound worker inputs. PostgreSQL decoding, backend memory, temporary
files and pgduck have their own resource costs. Snapshot filesystem floors
apply at admission and use estimates. Include worker log retention in the data
filesystem budget when using its default log directory. [Admission controls](../guides/native-pressure.md) · [Snapshot measurement](../guides/managed-direct.md#register-and-verify) · [Worker logs](../guides/operations.md#structured-worker-logs)

The provider must establish the actual slot policy, storage headroom and
checkpoint safety margin before enabling capture on a database serving the
application. Record `SHOW max_slot_wal_keep_size` on the primary. Size a
finite ceiling and earlier WAL and filesystem alerts from measured peak WAL
generation and the time to detect and intervene. PostgreSQL enforces the
ceiling at checkpoints. Ordinary WAL, archive delays and other slots also
consume space. Stopping the subscriber preserves its slot and WAL can keep
growing. Loss of unpublished history requires an explicit rebuild. [Pressure diagnosis and recovery](../guides/native-pressure.md#respond-to-pressure)

Hosted qualification needs the settings and limits from the actual provider, plus a
rehearsal through the application pool on the exact runtime and storage plan.
Measure application errors and latency, free data and WAL space, slot health,
and durable feedback during an outage and catch-up at the intended write rate.
Verify alert delivery with time to intervene and demonstrate explicit rebuild
after history loss. Where the provider exposes only unlimited slot retention,
the retained-WAL alarms provide detection. A provider-supported protective
response with a tested response window is still required. The local tests
establish the failure and recovery contracts within their measured envelopes.
