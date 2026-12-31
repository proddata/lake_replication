# M4 development integration

On 29 December 2026 eight focused Linux ARM64 fixtures passed 263 recorded
checks. All eight original Compose projects and the separate restored project
cleaned up successfully. These are short development
checks on PostgreSQL 18.6 with local Iceberg and MinIO. The build came from a
modified checkout at `75ef217f6940b5dddb11861e41277855542b64a9`.
Its beta.5 filename does not identify a released artifact.

The [evidence summary](../evidence/2026-12-29-m4-installed.json) records the
archive SHA-256, installed payload identities, runtime images, fixture manifest
digests and raw result digests. Raw results and captured fixture sources are
local to the development machine. The earlier integration and a failed
exploratory handoff are retained separately. The failed run lacked the Python
session helper in the container. Copying the captured tests with their directory
structure intact resolved the import.

| Installed fixture | Recorded checks | What passed |
| --- | ---: | --- |
| Operations | 48 | Managed CDC and restart, healthy and stopped monitor states, schema and input diagnostics, journal permissions and contention during administration, worker generation identity and administrative lookup after drop |
| Filesystem pressure | 9 | Snapshot refusal preserved the slot and avoided partial activation, then replication continued |
| Snapshot handoff | 29 | Private staged activation preserved the slot and bound the staged relation. Managed CDC replayed two retained commits and published a third. All six rows matched and feedback converged with publication and replay |
| Schema cutover | 36 | The private owner append rolled back and committed against local Iceberg. CDC resumed and queued writes blocked the next change |
| Journal retention | 9 | Read-only report, access checks, bounded cleanup, failed copy reset and stream abort |
| Storage outage | 38 | The source accepted 320 rows in five transactions with storage offline. Critical WAL pressure cleared after restoration and the same generation caught up |
| Invalidated slot | 42 | The monitor recommended an explicit rebuild before and after database restart. A fresh subscription captured the missing data, continued CDC and left the original mirror available |
| Coordinated cold restore | 52 | A second project recovered both subscriptions, replayed a pending commit and processed new writes using restored Iceberg objects |

A deferred trigger held the first CDC publication before commit. At that
point a second session still saw the original four rows and zero published
commits. The slot had not acknowledged beyond the activation boundary.
The fixture terminated the blocked publisher and waited for a different
backend in the same generation. Its second pre-commit observation still
showed the original rows and durable receipt. After release,
PostgreSQL compared the WAL positions as `pg_lsn` values and required forward
progress after replay and again after the new commit.

A second handoff used the installed private keeper and a temporary controller
in an empty database. It staged three original rows, verified every input
byte count and materialized the original values in Iceberg. After rollback
and a committed retry with the response discarded, the receipt and slot
positions survived cleanup. Releasing the launcher allowed the installed
worker to replay three retained transactions and publish a fourth. All five
final rows matched on the same target and generation. The initial CDC
assertion expected one transaction and missed two earlier autocommitted
fixture statements. The corrected check counts all three.

The operations fixture held the cooperative writer fence from drain through
stop, added a nullable column inside a transaction, verified the candidate
column and rolled back the change. Slot feedback remained unchanged. The
check relies on an independently established quiet boundary.

The schema fixture holds the cooperative writer fence while draining and
stopping the subscription. The private owner function flushes a logical
marker and checks the inactive slot for queued output. The fixture observes
both rollback and commit from an independent connection, checks unchanged
feedback and the original mirror OID, and publishes an update and insert
using the new column. A queued transaction blocks a second append.

Counts include repeated prerequisite checks. Each of the eight installations verified the
optional ordered-projection prerequisite profile. This establishes runtime
compatibility for these fixtures. It does not show that the publisher used the
optimization or establish performance for the default profile.

## Coordinated cold restore

The [restore fixture](../../tests/local_iceberg/managed_cold_restore.py) stops
both subscriptions, commits an application transaction while they are
stopped and shuts down PostgreSQL, pgduck and MinIO. It checks the PostgreSQL
control file for a clean shutdown and mounts the original data volumes
read-only. The destination volumes must be empty. It copies the entire
PostgreSQL data directory and MinIO store, including the bucket policies,
and compares file digests before startup. The packaged offline checker
rejects a copy of the older object store paired with newer PostgreSQL data,
then accepts the matching pair. This depends on a trusted external manifest
and independent verification that both services have stopped.

A separate Compose project starts a fresh pgduck cache. The fixture installs
the same archive before PostgreSQL startup and recreates the two disposable
login files with matching ownership, permissions and hashes. It bypasses
bucket initialization. Before enabling either subscription, the fixture
checks the restored cluster and database identities, native target binding,
slots, native receipt, journal checkpoints and copy state, Iceberg metadata
locations and exact mirror contents. It then checks retained replay and a
new application transaction on both paths.

The first trial reached recovery but a nested test step lost its reporting
state during cleanup. The second trial exposed a shared source row lock at
`report_native_service_cycle` during concurrent startup. The supervisor
parked the native subscription with `startup_failed` while the journaled
subscription resumed. Native supervisor control statements and native
credential lookup now retry a confirmed `55P03` on the same connection only
when PostgreSQL returns to idle. Six backoffs total 1.575 seconds. An
interrupted connection, a failed transaction or a different SQLSTATE exits
that retry path immediately. The operations fixture holds the shared source
row across consecutive control polls and checks supervisor and sender identity.

This rehearsal uses a clean shutdown and same-host volume copies. Backup
storage independence, online backup, point-in-time recovery, loss of the
host and the production recovery time objective remain untested.

## Additional lifecycle and reader checks

The standard integration target passed the native lifecycle fixture,
including failed startup and continued journaled replication. Its reader
refused the development archive because the source revision carried the
`-dirty` suffix. The separate development reader target requires the
checkout base revision and modification marker, verifies the local archive
checksum and checks the ordered-projection runtime. The marker cannot prove
that two modified checkouts contain identical source. This target fixes
the workload at 320 transactions and rejects the pilot image setting.

The additional lifecycle and development reader runs passed 11 and 43
recorded checks respectively. The worker published all 320 original
transactions exactly once. The concurrent reader returned eight consistent
results without errors. Durable feedback caught up 1.99 seconds after the
last write. These observations cover a short run on this machine.

## Repeat the short checks

Use a Docker host with the ARM64 fixture image from the evidence summary.
The local image tag can move, so compare its image ID before interpreting
results. The build below packages the current checkout. A new build can differ
from the recorded archive.

```sh
export DOCKER_CONTEXT=desktop-linux
export PUSH_PG_LAKE_IMAGE=lake-local-iceberg:pilot-fixture-36a4e99
export PUSH_STORAGE_IMAGE=quay.io/minio/minio@sha256:a1ea29fa28355559ef137d71fc570e508a214ec84ff8083e39bc5428980b015e
export PUSH_STORAGE_INIT_IMAGE=quay.io/minio/mc@sha256:aead63c77f9db9107f1696fb08ecb0faeda23729cde94b0f663edf4fe09728e3
docker image inspect --format '{{.Id}}' "$PUSH_PG_LAKE_IMAGE"
out=$(mktemp -d)
PLATFORM=linux/arm64 ./deploy/install/build-bundle.sh "$out"
export LAKE_MANAGED_NATIVE_ARCHIVE="$out/lake_replication-0.1.0-beta.5.tar.gz"
unset LAKE_PILOT_RUNTIME_IMAGE_ID
make test-installed-m4 test-installed-recovery test-installed-restore test-installed-schema
python3 tests/local_iceberg/managed_native.py
make test-installed-reader
```

The pilot image variable selects the separate clean-checkout candidate checks.
Each development fixture prints the path to its local results under
`.qualification/`. Preserve those results before removing the archive.

With a local PostgreSQL 18 installation selected via `PG_CONFIG`, run
`make check-fast test-postgres-fast test-streaming-fast check`. The fast pass recorded 108 Rust
passes and two ignored tests, plus 209 Python cases including two skips.
All 12 disposable PostgreSQL fixtures passed, including keeper recovery across
a controlled restart. The streaming target ran 24 spill tests, six direct
prototype tests and five Python tests. These overlap with the fast pass.
The 24 spill tests also passed offline on Linux ARM64 with the pinned Rust
builder. The broader repository check passed and repeats some fast tests.

## Recovery follow-up

A subsequent build from the same modified base passed **74 installed checks**
across two disposable projects. The evidence summary records the new archive,
fixture digests and preliminary runs under `recovery_followup`. The earlier
eight-fixture suite and reader results belong to the preceding build.

- The handoff passed 32 checks. A replacement copier resumed at key zero
  after PostgreSQL terminated the first copier backend. Two fresh readers
  verified both pages against the original export. The recovery function
  rejected an unreleased keeper, stale identities and inconsistent totals.
  It confirmed the original target before dispatch. The installed worker
  replayed all three retained commits and continued publishing.
- Schema cutover passed 42 checks, including the journaled regression.
  Unregistered sources, oversized names, duplicate columns, a conflicting
  reader and pending writes prevented cutover. The receipt, feedback and
  frozen mapping survived each refusal.
- The updated fast suite passed 110 Rust tests with two ignored and ran
  209 Python cases with two skipped. All 12 PostgreSQL fixtures passed.
  The recovery transaction prevented a conflicting DDL lock and service
  update while allowing the lock needed for ordinary writes. The heap
  schema tests covered both WAL scan limits. All 26 spill tests also
  passed offline on Linux ARM64, including refusal to remove a replaced
  payload and retry of an interrupted reservation cleanup.

Repeat the affected installed tests with the archive and images selected above.

```sh
python3 tests/local_iceberg/managed_snapshot_handoff.py
make test-installed-schema
```

## Supervisor admission follow-up

The next development archive adds automatic reconciliation and CDC admission
for a committed private keeper activation. The `supervisor_followup` entry in
the [evidence summary](../evidence/2026-12-29-m4-installed.json) records the
archive and fixture identities separately from the preceding builds.
The three installed fixtures passed 126 checks. Handoff contributed 36,
operations 48 and invalidated-slot recovery 42. The latter exercised a
database restart and explicit rebuild while preserving the previous mirror.
The journaled subscription continued publishing in both coexistence runs.

The installed handoff observed two completed preparation calls on the same
supervisor connection. The live keeper remained charged and slot feedback
stayed fixed. After the guard and exporter closed, the supervisor reconciled
cleanup and recorded successful verification before starting CDC. It replayed
three transactions, then a new generation published a fourth after a stop and
resume. The mirror OID and original activation receipt survived. Separate
rolled-back faults demonstrated that missing activation state, inconsistent
copy totals and unverified progress prevented dispatch.

The fast checks passed 113 Rust tests with two ignored and ran 209 Python
cases with two skipped. All 12 local PostgreSQL fixtures passed. The Linux
ARM64 builder passed 28 spill tests. The scoped current and obsolete owner
inventory calls use a simulated database connection in the Rust tests.
Managed capture still uses non-streamed pgoutput.

## Abandonment and cleanup follow-up

A subsequent ARM64 development archive passed **91 installed checks**
across two projects. The handoff fixture passed 43 checks, including
abandonment before activation. The operations fixture passed 48, including
ordinary bootstrap and continued journaled replication. See
`abandonment_followup` in the [evidence summary](../evidence/2026-12-29-m4-installed.json).
The earlier handoff run on the same archive is recorded separately to avoid
counting repeated checks.

The fixture staged two rows and terminated the temporary exporter. The
remaining guard kept the reservation charged. After the guard exited, an
independent reader held a lock on the staging heap. The supervisor completed
another two polls without advancing feedback. Releasing the lock allowed
cleanup and a fresh bounded copy of four current rows. A subsequent source
commit reached the mirror. The retained slot's statistics reset timestamp
remained unchanged throughout this isolated run. Separate fault injections
verified that missing progress, a missing activation receipt and a disabled
stage trigger each blocked dispatch and preserved the reservation and heap.

The fast checks passed 115 Rust tests with two ignored and ran 210 Python
cases with two skipped. All 12 disposable PostgreSQL fixtures passed,
including monitor checks for keeper state, age and access restrictions.
The Linux ARM64 builder passed 30 spill tests. Workers using a single
coordinator directory must agree on limits while claims or generations
remain. Separate directories on the same filesystem still require coordination.

## Installed worker and shared spill follow-up

The development archive with SHA-256
`58e5efab9f21432966808d6afa865f1a069090c7ca62fad9149319eabcd7fb68`
was built after limiting JSON encoding to the first overflowing row and
suppressing error details from private copy and activation calls. A separate
PostgreSQL 18.6 query check exercised empty input, byte overflow after one
row, a terminal page after a lower bound, an oversized first row and row
limit lookahead.

The rebuilt archive passed 49 installed snapshot handoff checks and 48
operations checks. Both disposable projects cleaned up successfully. The
fixture installed the private selector and scoped functions. The initializer
created the keeper and replaced a copier terminated during its second page.
The new attachment resumed after key zero. Independent verification and
activation preserved all three original rows. A retained transaction and
a new commit reached the same target on the original slot and generation.
Operations covered default direct bootstrap and continued journal publication.
The evidence summary records these runs under `worker_keeper_followup`.

The fast suite passed 122 Rust tests with two ignored and ran 210 Python
cases with two skipped. All 12 PostgreSQL fixtures passed. The first fast
run caught stale worker hashes in the batch-capacity experiment. Both pins
were refreshed and the guard still checks the single ceiling change.
Linux ARM64 passed 34 spill tests and two streaming capture tests. The
latter used protocol fixtures and real spill files to check interleaved
transactions, replay, feedback and quota refusal.

## Private managed streaming follow-up

The Linux ARM64 archive with SHA-256
`65de80523b770d16a6e66d629c6bcde92f3db60e331ea5701490a31a4f59c855`
passed 39 checks in the [installed streaming fixture](../../tests/local_iceberg/managed_native_streaming.py).
The fixture confirmed that private calls lacked default grants and held
back supervisor dispatch while running the installed direct binary.

| Observation | Published LSN | Replay floor and confirmed flush | Source commits published since bootstrap |
| --- | --- | --- | ---: |
| Before streaming | 0/262ABF8 | 0/262ABF8 | 1 |
| Short commit while the first transaction was open | 0/275EC40 | 0/262ABF8 | 2 |
| First transaction committed in five chunks | 0/2760C90 | 0/2760C90 | 3 |
| Injected exit after the next short commit | 0/27F80A8 | 0/2760C90 | 4 |
| Replacement published the earlier transaction in three chunks | 0/27FA2C8 | 0/27FA2C8 | 5 |

The first open transaction contained 1,024 rows. The replacement reconstructed
512 earlier rows and one later row from the retained slot. Full mirror and
source comparisons passed. The injected exit followed a confirmed commit
and allowed file cleanup. It exercised neither a hard crash nor an ambiguous
COMMIT reply. A Rust wire fixture tested loss of the COMMIT response.
Ordinary supervisor dispatch resumed and the journaled subscription continued.

The same archive passed 49 snapshot handoff and 48 operations checks.
All three disposable projects cleaned up successfully. The evidence summary
records 136 checks under `managed_streaming_followup` and keeps the earlier
30-check streaming run separate to avoid double counting.

The fast checks passed 125 Rust tests with two ignored and ran 210 Python
cases with two skipped. All 13 PostgreSQL fixtures passed. Linux ARM64
passed 34 spill tests and 11 direct binary tests.

## Supervised streaming recovery

The development archive with SHA-256
`2b17f0365ecf0ce7a74d44b21e4fb4669368ddd53438be3a78eb6e68c781f8f4`
ran on the same Linux ARM64 runtime. The [supervisor fixture](../../tests/local_iceberg/managed_stream_crash.py)
installed an owner-controlled selector and private grants after a normal
bounded bootstrap. The two termination cases ran in separate projects.

| Terminated process | Checks passed | Published while pinned | Replay and feedback while pinned | Final published, replay and feedback |
| --- | ---: | --- | --- | --- |
| Direct capture child | 41 | 0/28865D0 | 0/2633E10 | 0/2893788 |
| Rust supervisor | 41 | 0/28865E8 | 0/26335A8 | 0/2891FA8 |

Each case held a 2,048-row transaction open while a later single-row
transaction published. After SIGKILL the launcher moved from generation 2
to 3. The successor reclaimed the old reservation, reconstructed the open
transaction from the retained slot and kept only the short commit visible.
One more row joined the open transaction before commit. All 2,050 affected
rows matched, both commits published exactly once, and no spill claims
remained. Journaled CDC continued.

An earlier supervisor run reached the expected visible row but failed a
text comparison of `[4000]` against `{4000}`. The final check compares
the count and ID. Both termination cases were rerun. The evidence summary
retains the preliminary results separately.

The [extent refusal test](../../tests/local_iceberg/managed_stream_pressure.py)
passed 34 checks. A manually launched worker refused a 1,024-row committed
transaction at 64 KiB without changing the receipt, feedback or mirror.
The worker released its claims. A replacement with a 4 MiB extent replayed
18 segments in the same generation. This tested an individual transaction
limit. Shared filesystem exhaustion remains open.

The same archive passed 39 interleaved streaming and handled-exit checks
and 48 operations checks. All five final projects cleaned up successfully.
The [evidence summary](../evidence/2026-12-29-m4-installed.json) records
203 checks under `supervised_streaming_followup`.

The fast checks passed 128 Rust tests with two ignored and ran 210 Python
cases with two skipped. All 13 PostgreSQL fixtures passed. The offline
Linux ARM64 builder passed 88 library, 11 direct and 18 supervisor tests.

## Shared spill capacity and monitoring

The Linux ARM64 development archive with SHA-256
`f358c99095b82cb66963cf3f500905a1be5922cea57cc475fc00c1ae8726b97d`
passed 176 installed checks across four disposable projects. All four
cleaned up successfully. The [evidence summary](../evidence/2026-12-29-m4-installed.json)
records their results and preliminary runs under `shared_spill_followup`.

| Fixture | Checks | Observation |
| --- | ---: | --- |
| [Shared quota](../../tests/local_iceberg/managed_stream_shared.py) | 47 | Two separate publications, logins and target schemas used one 6 MiB coordinator budget. Both mirrors converged after contention. |
| [Headroom and extent refusal](../../tests/local_iceberg/managed_stream_pressure.py) | 40 | A 1 TiB floor above the measured 829,289,865,216 available bytes blocked admission before decoding. A 64 KiB extent then refused a large transaction. A 4 MiB extent allowed replay in the same generation. |
| [Supervisor termination](../../tests/local_iceberg/managed_stream_crash.py) | 41 | The successor reclaimed the obsolete reservation and reconstructed the earlier transaction from retained WAL. |
| [Operations](../../tests/local_iceberg/managed_operations.py) | 48 | Ordinary managed capture, monitoring, administrative fences and journaled CDC passed. |

Each shared subscription had an 8 MiB subscription limit and a 4 MiB
payload extent. A's 1,536-row open transaction charged 4,202,496 bytes
including metadata. Both supervisors reported this same filesystem total.
The packaged monitor warned that the remaining budget could not fit a
second extent. B's 1,536-row source commit succeeded while A remained open.
B's failed reservation attempts left its receipt, digest and feedback intact.
After A committed, B recovered without changing either supervisor or launch
generation. Both subscriptions published one transaction each, the two
mirrors matched their respective sources, charges fell to zero and the
monitor returned to `ok`. Journaled CDC continued.

The first shared test timed out because B reserved the only available
extent for an empty stream segment from A's publication. Managed capture
now tracks the XID immediately and reserves before the first actual change.
An enrollment unit test initially expected the old behavior. It now checks
zero claims before append and one afterward. This test-only edit followed
the archive build. A second shared run counted retry starts from a log
offset that excluded the first attempt. The final fixture starts counting
at the original child's recorded PID and replay position.

The fast checks passed 128 Rust tests with two ignored and ran 214 Python
cases with two skipped. All 13 PostgreSQL fixtures passed. The Linux ARM64
builder passed 88 library, 11 direct and 18 supervisor tests. The headroom
case raised a configured floor without consuming host disk capacity. Actual
ENOSPC and inode exhaustion remain untested in this installed configuration.

## Incremental spill and filesystem exhaustion

The local ARM64 development archive on `75ef217f6940b5dddb11861e41277855542b64a9-dirty`
had SHA-256 `7405212fac5bf79ba2af3c127f97b06241d25ecea43c7c70bfce084b2458f12b`.
Seven disposable installations passed 312 checks and cleaned up successfully.
The [evidence summary](../evidence/2026-12-29-m4-installed.json) records the
archive contents, runtime identities, per-run fixture hashes and results under
`incremental_spill_followup`.

| Installed case | Checks | Result |
| --- | ---: | --- |
| [Incremental growth](../../tests/local_iceberg/managed_stream_shared.py) | 49 | A grew one claim from 1,056,768 to 2,105,344 charged bytes with the same inode. The 2.5 MiB budget blocked B until A published. Both subscriptions recovered automatically and matched their sources. |
| Fixed step | 47 | One 4 MiB step under a 6 MiB budget retained the previous contention behavior. |
| [Configured headroom and transaction maximum](../../tests/local_iceberg/managed_stream_pressure.py) | 40 | Both refusals preserved the receipt and WAL feedback. A replacement replayed in the same generation. |
| [Capture and supervisor termination](../../tests/local_iceberg/managed_stream_crash.py) | 41 each | Each successor removed the old claim, reconstructed a payload beyond the first step and preserved the short commit while the long transaction was open. |
| [Operations](../../tests/local_iceberg/managed_operations.py) | 48 | The ordinary managed lifecycle, monitor, generation fences and journaled replication passed. |
| Competing filesystem allocation | 46 | A competing writer exhausted bytes and then inodes on a private tmpfs during the same open source transaction. Both workers stopped before advancing feedback. Replay published all 1,024 rows exactly once. |

The [competitor](../../tests/local_iceberg/spill_competitor.py) observed
`ENOSPC` with zero bytes and 500 inodes free, then with zero inodes and
7,770,112 bytes free. Each time the installed worker saw a headroom failure,
released its claim and left open rows invisible. This test used manually
launched workers on an [8 MiB, 512-inode tmpfs](../../deploy/local/spill-disk.compose.yml).
It did not fill PGDATA, WAL or the host filesystem.

A separate Linux test used `make test-streaming-disk-race` to consume
all but one block after sampling space for a two-block append. The first
block reached the file before the write failed with `ENOSPC`. The failed
handle rejected reads and further appends. The ledger held the full grown
charge until verified discard. This Linux-only test and its Docker build
stage were added after the archive build. The installed binary was unchanged.

The short suite passed 131 Rust tests with two ignored, ran 214 Python cases
with two skipped and passed 13 PostgreSQL fixtures. Linux ARM64 passed 91
library, 11 direct and 18 supervisor tests. These development checks do not
qualify a persistent storage device, power loss or sustained contention.

## Dropped subscription spill cleanup

The ARM64 development archive built on `75ef217f6940b5dddb11861e41277855542b64a9-dirty`
had SHA-256 `849656c6b07c9a505720d99a4570a169e6955fbd5f0859f683c6058e5af41ba5`.
See `dropped_spill_followup` in the [installed evidence summary](../evidence/2026-12-29-m4-installed.json)
for component hashes, runtime, fixture identities and the observed ledgers.
All four installations cleaned up successfully. The 169 checks included
supervisor crash recovery (41), shared quota growth and automatic replay
(49), ordinary managed operations (48) and the drop test (31). Journaled
replication continued in each installation.

The [installed drop fixture](../../tests/local_iceberg/managed_stream_crash.py)
passed 31 checks. It killed a capture child with a grown claim and disabled
the subscription. A lock timeout during drop preserved the slot, stopped
generation, settings and payload without queuing cleanup. The successful
drop left a pending entry while a separate process held the claim lock.
The launcher recorded the failed attempt, then cleared the claim, owner
directory and path binding after lock release. The obsolete generation
remained identifiable. No successor supervisor ran. The independent
journaled subscription continued publishing.

The short suite passed 135 Rust tests with two ignored, ran 214 Python
cases with two skipped and passed 14 PostgreSQL fixtures. Linux ARM64
passed 94 library, 11 direct and 19 supervisor tests. The separate Linux
partial-write test was ignored in this run.

The [PostgreSQL fixture](../../tests/direct_management/native_spill_cleanup.py)
also checked a changed selector, unauthorized queue access, a different
timeline, retry ordering and exact generation pruning. The Linux tests
covered an unrelated live owner, a missing binding and nonblocking locks.
Automatic cleanup requires a binding recorded during supervised startup.
An unbound historical or manually launched generation still requires
administrative reconciliation.

## Managed streaming configuration

The standalone ARM64 development archive on `75ef217f6940b5dddb11861e41277855542b64a9-dirty`
had SHA-256 `a77ce55cb7386c8b9ccc2b4f92985dbbf1a503b3f3d70c4553a875f2658ae485`.
The [evidence summary](../evidence/2026-12-29-m4-installed.json) records
the archive, installed components and fixture sources under
`configured_spill_followup`. The four installations passed 230 checks
and cleaned up successfully. The capture crash run passed 63, the supervisor
crash run passed 66, dropped-subscription cleanup passed 53 and ordinary
operations passed 48. All four retained journaled publication. Use
`make test-installed-stream-configured` for capture and drop coverage and
`python3 tests/local_iceberg/managed_stream_crash.py --configured --kill-supervisor`
for supervisor replacement.

The [installed fixture](../../tests/local_iceberg/managed_stream_crash.py)
started in ordinary native mode with no spill tree or streaming grants.
An administrator enabled streaming on a stopped, initialized mirror.
The assigned worker could use all seven calls. The journaled worker could
use none of them. The controller refused a supplied path and an undersized
first reservation without creating directories. Disabling revoked grants.
Re-enabling reused the same directory identities and stopped generation.
Running subscriptions refused changes. The supervisor replacement run also
checked the mode 0600 marker, rejected a replacement registry with the same
owner and permissions and resumed after restoring the original directory.

The fast suite passed 135 Rust tests with two ignored, ran 214 Python
cases with two skipped and passed 15 PostgreSQL fixtures. The [configuration
fixture](../../tests/direct_management/native_stream_configuration.py)
used a real logical slot with a stub for filesystem provisioning. It checked
authorization, invalid limits, rollback, stale identity and a lagging replay
floor. The installed tests used the packaged C provisioning function.

## Initializer and verification recovery

On 30 December the Linux ARM64 development bundle
`dcfc24243429d959ed7b8c3416dd6ce276060ee98137088e82c212e84e30bee1`
passed 58 installed snapshot handoff checks, 48 managed operations checks
and 66 configured streaming supervisor crash checks. Both regression runs
also confirmed continued journaled publication. The [run summary](../evidence/2026-12-30-m4-snapshot.json)
records the runtime, source digests, observed positions and local raw result
identities. Run `make test-installed-snapshot-handoff` with the installed
fixture environment to repeat the snapshot subset.

With two rows per page, the installed worker replaced a killed copier
at key zero and replaced a disconnected verification reader under the
original export. Activation held the registration lock for an additional
three seconds. The worker activated the original rows and replayed the
intervening change through CDC.

In a separate run the fixture killed the initializer with page two
blocked. Supervisor 669 replaced process 672 with 687 in generation 2.
Attempt 6 was released without activation. Slot confirmation stayed at
`0/2B3E9D0` during restart. Attempt 7 copied all four updated rows from a
fresh export at `0/2B946C0`. The activation receipt recorded zero CDC
commits. One subsequent insert produced one publication and five final
rows. All three fixture projects cleaned up successfully.

## Private keeper input limits

On 30 December the Linux ARM64 development archive
`6c0ef3f6a93e763461169d98dca70416ac952004961f61912fe6dbc37c9f5cf3`
activated 250,000 rows containing 127,328,833 bytes of text. JSONB encoding
and array framing brought the input to exactly 134,217,728 bytes. The first
run completed uninterrupted. A second run killed the copier during page
129. At that point 131,072 rows and 70,353,392 encoded bytes were durable
and the mirror was absent. The replacement used epoch two on the same
attempt and export. All 245 pages passed verification.

The fixture independently compared the source and Iceberg rows in both
directions with `EXCEPT ALL` before and after one insert. Generation 2
published one CDC commit and the final mirror contained 250,001 rows.
The PostgreSQL reservation fixture also rejected requests one row or
one byte above the ceilings and checked activation against oversized
progress. [Run summary and digests](../evidence/2026-12-30-m4-keeper-scale.json)

Use `make test-installed-snapshot-large` to repeat the interrupted case.
The repeated padding compresses well. This run establishes correctness
for one input shape. Memory, temporary storage, WAL retention and
throughput under concurrent load remain unqualified.

## Keeper pressure and concurrent writes

On 31 December 2026 four installed Linux ARM64 projects used development
archive `3e77d5b6c89e180822c76c9d86231347dcb97a6548d8635993a9e836e6343cf2`.
The [local evidence summary](../evidence/2026-12-31-m4-keeper-pressure.json)
records 15 large copy checks, 59 handoff checks, 48 operations checks and
nine filesystem checks. All projects cleaned up. The filesystem probe
verified the installed profile and binary identities. The other three also
checked the reader runtime. Journaled publication continued in the operations
probe.

The private keeper used a 1 GiB retained WAL limit and one-byte filesystem
floors to exercise the configured checks. After 128 pages the fixture
updated keys 1 and 132097, inserted 250001 and deleted 250000 in one
transaction. Slot confirmation stayed at `0/BFC3268` and the mirror remained
absent. The fixture terminated the copier. Its replacement completed all
245 pages on the same attempt. An activation trigger checked all 250,000
original rows and the zero-commit receipt at `0/C054200`. The retained
transaction published once. A subsequent insert brought generation 2 to
two publications and 250,001 rows. Exact source and mirror comparisons
passed after each publication.

The manual controller separately forced data and retained WAL refusals
during staging, a WAL filesystem refusal during verification and a retained
WAL refusal after the Iceberg write. Each left the mirror invisible and
feedback unchanged. The controller kept the export live and retried after
clearing pressure. The PostgreSQL fixture also checked unknown data space,
denied unprivileged access and cleanup under pressure.

These tests change thresholds to exercise refusal. They do not exhaust a
disk, establish safe production thresholds or measure peak memory,
temporary storage or sustained write pressure.

## Indexed readback and activation recovery

On 31 December 2026 we compared the grouped readback in the previous
Linux ARM64 archive with indexed readback in
`55f9db8db4afb9a58f129128c619634f3c576831d2b00a370d0629849541eb0a`.
All three large runs copied 250,000 rows in 245 pages at the 128 MiB limit.
The fixture killed the copier after page 128. In addition to the mixed
transaction at that point, two updates committed as staging resumed and
three more during verification. The mirror matched the original export at
activation. All six retained commits and one subsequent insert reached the
same generation. Independent two-way `EXCEPT ALL` comparisons passed after
replay and after the final insert.

| Observation | Grouped | Indexed | Indexed repeat |
|---|---:|---:|---:|
| Sampling window in seconds | 7.600 | 9.137 | 7.733 |
| Samples | 32 | 38 | 32 |
| Container memory at start in MiB | 490.8 | 491.1 | 492.7 |
| Highest sampled container memory in MiB | 1,086.0 | 943.4 | 953.8 |
| Highest sampled live temporary files in MiB | 255.8 | 127.0 | 127.0 |
| Increase in completed temporary file bytes in MiB | 386.1 | 129.8 | 133.2 |
| Highest sampled retained WAL distance in MiB | 156.3 | 156.3 | 156.3 |

The sampler polled every 250 ms from dispatch through keeper release and
dispatch verification. This includes the activation observation trigger
and may include early CDC. Both later full-table comparisons were outside
the window. The container cgroup includes cache and other processes. Live
files cover the PostgreSQL default temporary directory. Database counters
can lag and count completed files cumulatively. Samples can miss peaks.
The runs overlapped other isolated tests on the host. These observations
support lower temporary storage use on this input. They do not establish
a throughput improvement, a memory limit or a safe production threshold.

The handoff test blocked the receipt trigger after Iceberg write and
readback. It killed the verified initializer while the target and receipt
were still invisible. The supervisor released the old attempt and started a
new export without advancing slot feedback. The replacement included the
intervening source transaction in its initial copy and published one new
commit through CDC.

The separate last-retry test used the real supervisor backoff schedule.
The fixture rejected eight initializer starts. On start nine it committed
activation and returned an invalid OID. The initializer exited with an
error. The same supervisor verified the receipt and dispatched CDC on the
original generation. One new insert produced one publication. This covers
an invalid reply after commit. A process kill at that exact instant remains
untested.

The indexed archive passed 158 checks across five installed runs including
the repeat, managed operations and continued journaled publication.
[Run identities, sampler results and local evidence digests](../evidence/2026-12-31-m4-keeper-readback.json)
include the earlier grouped archive separately.

## Supervisor recovery and varied input

On 31 December 2026 five installed Linux ARM64 projects used archive
`ccd6cc93a4058b9de94619ee4ec3886326c052e968951796f9064f8799c57447`.
All 225 checks passed. The [run summary](../evidence/2026-12-31-m4-supervisor-recovery.json)
records 75 handoff checks, 66 configured streaming supervisor checks, 48
operations checks and 18 checks for each large input. Both regression
probes confirmed continued journaled publication. All projects cleaned up.

The fixture held the subscription advisory lock and observed two native
startup polls on backend 841 before releasing it. Later it killed only
supervisor 839 while activation was blocked in the receipt trigger after
the Iceberg write. Initializer 843 exited. No target or receipt was visible.
The launcher started supervisor 852 with initializer 855 on generation 2
without restarting PostgreSQL. Attempt 10 was released without activation.
Slot confirmation remained at `0/2C57550` while attempt 11 prepared a new
export. The replacement activated all four current rows at `0/2CBF9E8`
with zero CDC commits and then published one new insert. The lock hold
models contention separately from the process kill. This run did not
measure how long a dead supervisor's session normally retains its lock.

Both large cases copied 250,000 rows at exactly 128 MiB of JSONB input.
A mixed transaction committed during the pause after page 128. After copier
replacement, eight transactions during staging and twelve during verification
each updated a separate group of 128 rows. All 21 retained commits reached
the mirror in one publication. A new insert produced a second publication
and 250,001 final rows. Both independent comparisons passed.

| Observation | Repeated padding | Varied base64 text |
|---|---:|---:|
| Compressed bytes from 522,240 bytes of notes | 4,262 | 395,602 |
| Sampling window in seconds | 9.294 | 10.842 |
| Samples | 38 | 45 |
| Highest sampled container memory in MiB | 825.9 | 938.5 |
| Highest sampled live temporary files in MiB | 127.0 | 127.0 |
| Highest sampled retained WAL distance in MiB | 158.1 | 158.1 |

The compression check used zlib on the first 1,024 source notes before
dispatch. It characterizes input variability only. The resource sampler
uses the same scope as the indexed readback runs. Regenerating the varied
values in the activation observer adds work inside the measured window.
These two short runs overlapped on one host. They do not isolate the cost
of compressibility or establish steady-state capacity.

## Two-table snapshot handoff

On 31 December 2026 the Linux ARM64 development archive
`9206d2b314938c2305ca404d24f2c95f92273d2ae2271f0feb90adf033a1187b`
passed 13 installed two-table checks, 75 single-table handoff checks,
18 varied-input checks and 48 operations checks including journaled CDC.
All four projects cleaned up. The [run summary](../evidence/2026-12-31-m4-multi-snapshot.json)
records the archive and source identities, receipt boundaries and local
result digests. Use `make test-installed-snapshot-multi` for the focused case.

Both source heaps used one export at `0/263D9C8`. The fixture terminated
copier 144 after three rows on the first heap and two on the second had
committed to staging. Copier 146 resumed at key 20 on the second heap.
The first heap kept two epoch-one page receipts. The second kept its
first receipt and added two epoch-two receipts. Both targets remained
invisible to another session while the activation transaction was blocked.
Slot confirmation stayed at `0/259E170`.

The shared checkpoint recorded eight original rows and 284 encoded bytes.
The worker replayed a retained transaction with inserts, updates and
deletes across both tables and then published a fresh two-table insert.
Each transaction produced one publication in generation 2. Final rows
matched both sources. Cleanup removed both stages and the temporary slot.

The PostgreSQL fixture rejected incomplete or reordered guarded sets,
combined row and byte overruns, a missing second receipt, mismatched
mapping and copy totals. A lock on stage two rolled back cleanup of stage
one. The dispatch fixture uses simulated foreign targets. The installed
case used real Iceberg writes. The separate 250,000-row test used one heap.

## Integer keys and mixed table sizes

On 31 December 2026 the Linux ARM64 development archive
`57395218ee7a03e2b2c516a7a404e2571daeaba6d50fcae79b37686a2ad24c3b`
passed 11 typed, 12 mixed, 13 two-table, 75 handoff and 48 operations
checks, including continued journaled publication. All five projects
cleaned up. The [run summary](../evidence/2026-12-31-m4-snapshot-types.json)
records the installed runtime, source digests and activation receipts.

With `make test-installed-snapshot-typed` the worker copied five rows at
`0/2628C98` in three pages. The integer primary key spanned both signed
limits. Nullable boolean, integer, smallint and text columns retained
their declared types. A retained transaction moved the lowest key to
−3, changed the highest row, deleted another row and inserted a row.
The activation trigger still saw the five original rows. Separate scans
matched the source after replay and after the next commit.

The first typed run reached retained CDC before the reader failed to bind
a VALUES common table expression in the test's EXCEPT ALL query. That
error closed the test connection and interrupted its SQL cleanup. Project
teardown succeeded. The revised test compares the source with explicit
expected values in PostgreSQL and compares ordered JSONB rows from the
source and mirror. The original reader query remains a limitation.

With `make test-installed-snapshot-mixed` one export at `0/46A4998`
covered an empty bigint heap, three smallint keys including both limits,
and 131,073 bigint keys. The worker verified 1, 1 and 129 pages respectively.
The three terminal pages contained 0, 3 and 1 rows. After 32 large pages
a transaction changed all three sources. Feedback stayed fixed through
the activation pause. The worker published that transaction once and then
published a new cross-table transaction once. All mirrors matched their
sources after both commits. The final counts were 2, 4 and 131,074.

## Keeper input measurement and 32 heaps

On 31 December 2026 Linux ARM64 development archive
`b396ce66efb6b854f30ad58a493c07cb0141e7ad2d15a30bc9074711e1253816`
passed 12 installed checks at the 32-table limit, 13 mixed-size checks
and 48 managed operations checks including continued journaled CDC.
All three projects cleaned up. The [run summary](../evidence/2026-12-31-m4-keeper-input.json)
records source, archive and runtime identities and the per-table counts.

The administrator measurement matched the activated snapshot in both cases.

| Layout | Rows | Encoded bytes |
| --- | ---: | ---: |
| 32 small heaps, three rows each | 96 | 2,688 |
| Empty, three-row and 131,073-row heaps | 131,076 | 19,364,910 |

After 31 heaps had committed to staging, one transaction updated, deleted
and inserted a row on every source. A separate session saw no mirrors or
receipts and no feedback movement while activation waited. The original
three rows per heap matched inside activation. After replay, a new commit
added a fourth row to every heap. Both transactions published once and
all 32 mirrors matched the sources after each commit.

All 15 PostgreSQL fixtures passed on an isolated PostgreSQL 18.6 primary.
The reservation fixture rejected 33 registered and guarded sources without
leaving stages, receipts, reservations or slot changes. It then admitted
32 sources and reconciled the attempt. The measurement fixture checked
access, schema rejection, empty-page accounting and the row, byte and
single-page limits. The 32-table case used small inputs. Combined pressure
at the table and byte ceilings remains untested.

## Delegated native creation and recovery

On 31 December 2026 Linux ARM64 development archive
`57d2ea676e5a1f0ca9f9b25fa166b49401a027cfdb1a23e45f1037b5e8848005` passed
151 installed checks. The [delegated operator](../evidence/2026-12-31-m4-delegated-native.json)
run contributed 14 checks, the installation owner 13, the private recovery
suite 75 and ordinary operations 49 including journaled publication. All
four projects cleaned up. The [earlier opt-in run](../evidence/2026-12-31-m4-managed-resumable.json)
used an owner-only development archive before delegated registration.

The operator connected directly with membership in
`lake_replication_native_operator`. It lacked superuser, replication, role
creation, database creation, RLS bypass and broad administrator membership.
It could neither read nor insert source credential rows and had no direct
registration update, launch insert or delegation insert permissions.
The provider fixture provisioned a credential file, an explicit binding
and a separate non-superuser replication login authenticated with SCRAM.
Unbound creation, a different credential file, direct helper calls,
lifecycle operations with a changed binding and DROP inside a transaction
were rejected.

CREATE selected resumable copy before launcher dispatch. The controller
provisioned the persistent slot and the scoped worker API. Activation
copied 1,029 and 2,051 rows. The worker published one transaction across
both tables, then the operator disabled replication. A second transaction
committed while stopped. ENABLE advanced the generation from 1 to 2 and
published that transaction once using the original targets and activation.
Both mirrors matched their sources. The operator disabled and dropped
the subscription and the test checked slot and control removal.

This was a local provider simulation. Earlier negative tests showed that
PostgreSQL logged the submitted connection string on statement failure.
The disposable logins were removed. Those local logs have restricted
permissions and are excluded from the evidence summary. The final
collector redacted the generated password before saving diagnostics.
Server-side logging, authentication policy, extension installation,
worker launch, file provisioning and failover require provider validation
on Aiven. No hosted deployment was tested.

## SQL-managed native administration

On 31 December 2026 the [local Linux ARM64 administrator run](../evidence/2026-12-31-m4-native-admin.json)
used development archive
`9f418f3b17d76cc10b7f692393f3a3f05b2e47479418934180f82397d4d846a1`.
All 150 installed checks passed across four disposable projects. The SQL
administrator suite covered 12 checks, the restricted operator 14, private
recovery 75 and default operations 49 including journaled publication.
All four projects cleaned up. The PostgreSQL suite passed 15 fixtures.
The Linux Rust suites passed 130 tests and the separate 8 MiB tmpfs run
passed the disk contention test excluded from the ordinary suite.

The provider fixture installed the bundle, supplied a separate replication
login, configured loopback authentication and granted the administrator
database CREATE, CREATEROLE and membership in `lake_replication_admin`.
The administrator lacked superuser, replication, database creation and RLS
bypass privileges. It created its own worker, publication and schemas.
No credential file or provider binding was present.

The administrator could neither read the worker password table nor register
credentials for a login without ADMIN OPTION. The worker copied 1,029 rows.
After one transaction published, credential rotation while running failed.
The administrator disabled the subscription and waited for a full stop.
Clearing credentials still failed. The administrator changed the login
password and its stored copy in one transaction. SCRAM accepted the replacement
and rejected the original. Generation two published the queued transaction
once and the mirror matched all 1,030 rows. DROP removed the slot and control
state, and the administrator then cleared the credentials.

The fixture sampled Linux process arguments and environments for the supervisor,
initializer and direct worker. None contained the test passwords. This check
does not cover SQL logs, memory or backups. The fixture suppressed statement
logging for the administrator. PostgreSQL still stores recoverable passwords.
The test covered a fresh provider installation with local authentication.
Hosted Aiven behavior, trusted installation, upgrades and removal remain open.
See the [security roadmap](../roadmap/security.md#trusted-extension-installation).

## Trusted installation rehearsal

The [31 December 2026 ARM64 runs](../evidence/2026-12-31-m4-trusted-install.json)
used development archive
`bb7bb869e23894c455ef753b8833e2cafaba8b1843eb176917c9e176cf25e011`.
All 131 installed checks passed and all projects cleaned up. The trusted
control rehearsal contributed 14, ordinary provider installation with a
SQL administrator 12, default operations 49 and configured streaming
cleanup 56. Both operations suites verified continued journaled publication.
Configured streaming exercised the provider-installed ownership model.

The stock package denied extension creation by a non-superuser. In a
disposable PostgreSQL 18 fixture, the provider supplied a root-owned copy
of the control file with `trusted = true` and identical package SQL.
Role-specific `extension_control_path` settings exposed it only during
installation. A login with database CREATE alone was denied. An administrator
with CREATE and `lake_replication_admin` installed the extension, owned it
and lacked read access to the worker password table. The bootstrap superuser
owned the control schema, credentials table and launcher function. The same
administrator ran the SCRAM lifecycle, rotated credentials and removed the
extension after subscription cleanup. The test removed fixture schemas
before extension removal, so mirror survival across removal is unverified.

An earlier unversioned CREATE failed because the pg_extension_base hook
attempted to update provider-owned dependencies. Explicit
`VERSION '0.1.0-beta.5'` left prerequisite updates with the provider.
The first local PostgreSQL suite also reached reconciliation before the
disconnected keeper sessions had retired. The fixture now waits up to ten
seconds for both server sessions to exit. All 16 PostgreSQL fixtures passed.

Separate offline tests used the archive C library with source-generated
beta.4 and beta.5 development SQL. They rejected changed ownership and a
detached staging table, preserved a column grant with grant option and
verified a populated checkpoint after rollback. The isolated pg_lake cache
worker could not start its query engine. These results cover PostgreSQL
metadata only. The package still contains a single fresh-install SQL file.
The [trusted installation gates](../roadmap/security.md#trusted-extension-installation)
remain open for provider security review, hosted execution and safe upgrades
and removal with existing resources.

## Extension removal and upgrade rehearsal

The [31 December 2026 ARM64 summary](../evidence/2026-12-31-m4-extension-removal.json)
covers development archive
`4f855e09cbf9ae51d37ba3b998c76494b450c2a33476ffab0fb133dd709d2d7b`.
All five disposable projects cleaned up after 152 installed checks.
Default operations contributed 50, split-owner spill recovery 60, the
restricted operator 14, the ordinary SQL administrator 12 and the trusted
administrator 16. The 16 PostgreSQL fixtures and fast repository checks passed.

With the C library loaded, the extension member deletion hook inspected
registrations and pending cleanup under PostgreSQL's deletion locks.
The journaled subscription alone prevented removal. The trusted administrator
received SQLSTATE `55000` while native replication was running and again
with a stopped registration. Rotation and catch-up still succeeded.
After subscription removal, the fixture supplied uncommitted slot and spill
cleanup rows separately and checked direct removal, `CASCADE` and `DROP OWNED`.
Clean removal preserved table identities, all 1,030 mirror rows and the three
cluster roles. The installed catalog checks found no PUBLIC execution on
control-schema security definer functions and required fixed search paths
ending in `pg_temp`. Only the registered worker among the three tested logins
could execute `prepare_native_worker`.

The configured streaming test used provider administration and a customer
extension owner. After capture termination, an abandoned claim stayed charged
while locked. The launcher removed it after release without a replacement
supervisor. Journaled publication continued. The customer owner removed the
extension after subscription cleanup and both journal mirrors still matched.
Both split-owner projects used test-only control files. The distribution
continues to require provider installation. No hosted service was exercised.

A separate [offline SQL rehearsal](../../tests/local_iceberg/development_upgrade.sql)
used the same archive library with source-generated beta.4 and update SQL.
Seven checks covered refusal for enabled workers, inconsistent owners,
detached membership, custom grant chains and ambiguous targets, then
transaction rollback with split ownership, committed conversion and
schema dump grants. Checkpoint values, journal state and staged copy data
survived. `pg_dump` warned about dependency loops in pg_lake types and
circular checkpoint foreign keys. The rehearsal inspected emitted grants
without restoring a dump. Its target was a heap. Packaged in-place upgrade,
Iceberg migration, restore and provider qualification remain open.

## Local source credentials and journal recovery

The [31 December ARM64 results](../evidence/2026-12-31-m4-local-source-and-upgrade.json)
cover a fresh beta.5 archive and two separate development migrations.
All 174 checks across six installed projects passed and each project cleaned
up. The fast suites and 16 isolated PostgreSQL fixtures also passed.

The non-superuser administrator used a role-scoped trusted control copy,
bound the SCRAM source password as a protocol parameter and created a subscription with
`CONNECTION 'lake_local'`. The worker copied 1,029 rows and published a
change. The administrator stopped it, rotated both passwords and resumed
publication in generation two. The extension data dump contained the
subscription and neither generated secret. This check covers the local
SQL-managed profile. Inline connections, bind parameter logging, physical
backups and privileged access need separate protection.

The [populated Iceberg test](../../tests/local_iceberg/managed_iceberg_upgrade.py)
passed 21 checks on a journaled subscription. An enabled subscription
blocked the update. Rollback and commit retained the mirror, reader access,
checkpoint, initial copy and original slot. After commit the worker replayed
an update, delete and insert from retained WAL, published a live insert and
drained with three rows and a new Iceberg metadata location.

The [offline heap test](../../tests/local_iceberg/development_upgrade.sh)
passed nine checks including a custom-format logical restore to a separate
database. The data pass needed disabled triggers for circular foreign keys.
That skipped journal target claims. Validation detected the gap and the
provider rebuilt one claim using the restored target identity. A second pass
added none. Conflicting claims and enabled subscriptions blocked repair.
The original database binding remained invalid. All four checkpoint positions,
journal state, both staging stores and column grants survived. The pg_lake type
dependency and checkpoint cycle warnings persisted.

Both migrations used source-generated beta.4 and update SQL with the current
library. The archive ships fresh installation only. Matching historical
binaries, logical restore of Iceberg data, hosted Aiven execution and a
production trusted control file remain unqualified.

## Packaged development update and read-only Iceberg restore

The [31 December ARM64 evidence](../evidence/2026-12-31-m4-packaged-upgrade.json)
records two builds with identical worker binaries, C library, control file
and fresh SQL. The development build added a separately checksummed
provider-only update. Both used PostgreSQL 18.6 and source-generated
beta.4 SQL with the new library. The ordinary build remains fresh-only.

The [offline rehearsal](../../tests/local_iceberg/development_upgrade.sh)
passed 12 packaged checks and nine checks with the ordinary archive and
injected migration SQL. The first packaged restore lost a reader's schema
USAGE because PostgreSQL recorded the existing grant as an extension
default when adding the native operator grant. Using the migration grant
helper kept the reader grant visible to pg_dump. The rerun verified actual
reader access after restore and identical extension membership and dump
registrations across the upgraded and freshly restored databases. Existing
pg_lake type dependency and checkpoint cycle warnings persisted.

The [packaged Iceberg rehearsal](../../tests/local_iceberg/managed_iceberg_upgrade.py)
passed 35 checks. It preserved a populated journaled mirror through rollback
and commit, took a stopped logical backup and replayed retained changes
before a live insert. A second database attached the older metadata file
read-only and rebuilt the claim against a new local OID. The reader saw the
original two rows and checkpoint while the live mirror held three rows.
The launcher returned an enable attempt to stopped and the clone could
not drop the original slot. The original slot, mirror and checkpoint and
the MinIO keys, ETags and sizes were unchanged by the clone rehearsal.

The ordinary archive passed 50 operations checks including journaled
publication and 17 administrator checks with the role-specific trusted
control overlay. All three projects cleaned up. Fast checks and 16 isolated
PostgreSQL fixtures passed. Hosted installation, upgrade from historical
executables, writable recovery and recovery after object loss remain open.

## Fresh rebuild and administrator revocation

The [31 December fresh-install results](../evidence/2026-12-31-m4-fresh-rebuild.json)
record 139 passing checks across four isolated projects on the same Linux
ARM64 archive. Every project cleaned up. The fast suites, six installer
tests and 16 PostgreSQL 18 fixtures also passed.

- The [journaled rebuild](../../tests/local_iceberg/managed_iceberg_rebuild.py)
  passed 28 checks. The stopped mirror had two rows while the application
  backup held three. A logical clone attached the two-row snapshot read-only
  and remained fenced. A separate database restored the application heap,
  bootstrapped all three rows into a new writable mirror and published a
  mixed insert, update and delete. Removing its subscription left the
  original slot, checkpoint, mirror and object inventory unchanged.
- The [native rebuild](../../tests/local_iceberg/managed_native_slot_loss.py)
  passed 42 checks. PostgreSQL invalidated an idle slot. The monitor reported
  critical status and the worker refused to continue without retained history.
  A new subscription copied a change made after slot loss, published a
  subsequent insert, retained the old mirror and restored healthy status.
- The [administrator lifecycle](../../tests/direct_management/native_snapshot_selfservice.py)
  passed 19 checks using a role-scoped trusted control file. After revocation,
  the extension owner could neither enable nor drop the stopped subscription,
  read status, change worker or source credentials, or clear credentials.
  A non-inherited grant also failed at CREATE before source discovery.
  Re-grant restored access in the original session and publication resumed
  after credential rotation.
- The [operations regression](../../tests/local_iceberg/managed_operations.py)
  passed 50 checks, including continued journaled publication.

The [installer fixture](../../tests/direct_management/native_shared_role_preflight.py)
separately exercised committed role changes across two databases with
minimal prerequisite definitions. Both installations reused the same
three group roles. Revocation removed inherited access in both databases
and blocked reinstall until re-grant. This leaves concurrent changes
during installation, active worker revocation, hosted Aiven behavior and
application reader cutover unverified. The stock control remains untrusted.

## Active revocation and reader routing

The [31 December ARM64 results](../evidence/2026-12-31-m4-active-revocation.json)
cover PostgreSQL 18.6 with a fresh development package. All 157 installed
checks passed across five projects. These included 57 rebuild and reader
checks, 50 operations checks with continued journaled publication, 23 trusted
administrator checks, 13 ordinary administrator checks and 14 restricted
operator checks. Every project cleaned up. The fast suites and 16 isolated
PostgreSQL fixtures passed. Only the trusted administrator fixture exercised
active revocation and the `lake_local` credential dump check. The trusted test
used a role-specific control copy. The standard archive still requires
provider installation.

The [administrator fixture](../../tests/direct_management/native_snapshot_selfservice.py)
ran the packaged read-only preflight with an unmanaged worker and with the
dedicated login. The script rejected the first and accepted the second.
Provider authentication, worker execution and object storage remained
explicitly unverified by SQL. The trusted test also checked the failure
report after revocation.

The provider revoked inherited administrator access between transactions
while the native supervisor and slot were active. The launcher stopped the
worker and preserved the slot feedback position and publication receipt.
The fixture committed a source insert while access was withdrawn. Re-grant
left it pending for three launcher intervals. ENABLE failed while the worker
had NOLOGIN. Once both logins were authorized, explicit ENABLE advanced the
generation and published the pending change without repeating the snapshot.

The [reader rehearsal](../../tests/local_iceberg/managed_iceberg_rebuild.py)
opened three PostgreSQL sessions as a dedicated login. New connections
read the original journaled mirror, the rebuilt mirror and then the original
again. All returned the same rows at a quiet boundary. Existing connections
retained their database and prepared statements through each switch.
The rebuilt connection subsequently saw the mixed CDC transaction and the
same rows after subscription removal. Both databases denied application
heap and checkpoint reads, mirror writes and schema creation.

These tests used local connections. An already admitted transaction can
finish, and revocation restored between polls may go unobserved. They do
not qualify a hosted Aiven service, a real application pool, or rollback
after divergent writes.

## Managed administrators and shared pressure

The [development evidence](../evidence/2026-12-31-m4-shared-pressure.json)
records fresh installations on PostgreSQL 18.6 Linux ARM64. The
[administrator fixture](../../tests/local_iceberg/managed_snapshot_handoff.py)
ran with `--selfservice-worker` and both settings of `--aiven-admin`.
Both logins had CREATEROLE, database CREATE and inherited
`lake_replication_admin`. The second also had CREATEDB and REPLICATION.
Neither had superuser or BYPASSRLS. The provider-installed path used the
stock control file. The separate `--trusted-install` runs used a scoped
test overlay. The local role attributes reproduce only part of a hosted
service's authorization model.

In the overlay runs a test hook blocked the second snapshot page after
1,024 rows had committed privately. Revoking the administrator grant and
releasing the hook stopped the supervisor and removed the temporary
exporter. The retained slot stayed at its original feedback position.
Re-grant alone left publication stopped. Explicit ENABLE cleaned up the
abandoned attempt and copied 1,029 rows from a fresh snapshot. The
administrator saw the staged byte charge during copy and zero after recovery.

The [reservation fixture](../../tests/direct_management/native_snapshot_reservation.py)
checked competing transactions, page refusal, rollback and release of the
database staging budget. The [two-subscription fixture](../../tests/local_iceberg/managed_stream_shared.py)
separately exhausted the running subscription and configured CDC buffer
limits, then exercised shared spill pressure and automatic replay. The
monitor compared restart positions against a common WAL sample. This
measures the oldest retained range across observed native slots in one
database. Physical disk consumption, peak memory and sustained contention
remain unqualified. The [pressure guide](../guides/native-pressure.md)
describes the limits and their defaults.

## Administrator admission and WAL alerts

The [development record](../evidence/2026-12-31-m4-admission-and-wal.json)
covers a fresh Linux ARM64 bundle and isolated PostgreSQL 18.6 fixtures.
The [capacity fixture](../../tests/direct_management/native_admin_capacity.py)
checked the packaged administrator report from an ordinary login. A live
replication connection exhausted the requested sender headroom. A temporary
physical slot then exhausted the requested slot headroom. Both checks
passed at the reduced available counts. This is a point-in-time observation
across all databases. No resources are reserved.

The [trusted installation fixture](../../tests/direct_management/native_shared_role_preflight.py)
paused the script before the authorization check under READ COMMITTED.
A second session committed the provider revoke. The installer received
42501 and its transaction rolled back, including a marker schema. The
stub prerequisites survived. Re-grant allowed a new installation. The
fixture runs the package guards with a test payload. It does not exercise
revocation after the guards have authorized package migrations.

The [CDC rehearsal](../../tests/direct_management/native_snapshot_selfservice.py)
held a mixed insert, update and delete at deferred trigger execution for at
least three launcher intervals after revocation. While blocked, the previous
rows, receipt and confirmed slot position remained visible. The initial test
also expected unchanged transient worker status. The revised test allows
capture to disconnect while the publisher resolves its admitted transaction.
After release only that transaction published. Re-grant left the subsequent
source update pending. Explicit ENABLE published it once on the same slot
and mirror, with matching receipt, replay floor and confirmed flush position.
Both administrator paths used a login with CREATEDB, CREATEROLE and
REPLICATION. The blocked transaction used the role-scoped trusted overlay.

During shared spill contention, the packaged monitor reported a warning
with default options. A one-byte critical threshold on the same two live
registrations produced exit 2 and a native WAL finding. Both subscriptions
replayed after pressure cleared, and the journaled mirror continued to
publish. The one-byte threshold forces the alert in a test. Operators should
size alerts from measured WAL generation and available disk headroom.

The first snapshot reservation run reached the cleanup check while a
keeper backend could still be visible. The fixture now waits for both
backend exits before expecting lock contention on the second stage.

## Remaining boundaries

Fresh installations default to bounded bootstrap. The experimental
managed opt-in requires a trusted worker, an existing target namespace,
a single smallint, integer or bigint primary key per heap and a live keeper
for copier replacement. Ordinary columns may use boolean, smallint, integer,
bigint or text. Installed tests cover 1, 2, 3 and 32 heaps. The private
receipt schema changed on fresh installs. Upgrade of existing private
attempts and activation receipts has not been tested. Recovery at
other crash points, including simultaneous database and supervisor loss,
and copies beyond 250,000 rows or 128 MiB of encoded input remain open.
Cooperating workers must share the trusted registry to coordinate spill
roots per filesystem. The administrator command provisions a common
registry within one PostgreSQL cluster. Cross-cluster spill coordination,
restore onto different directory identities and sustained contention
remain outside these checks. Automatic schema changes remain disabled. Journal worker credentials are scoped, while
the full worker grants still require a shared trust domain for staged data.

The [replication roadmap](../roadmap/replication.md) tracks remaining
implementation and pilot work. Endurance, failure recovery under load,
architecture coverage and [release gates](../roadmap/release.md) remain open.

## Automatic nullable additions

On December 31, 2026 the [additive fixture](../../tests/local_iceberg/managed_schema_additive.py)
passed with ordered native publication on two Linux ARM64 local catalogs.
The source owner had no mirror schema access. With the worker stopped, the
fixture inserted and updated rows, appended a text column and inserted
another row in one transaction. It appended a quoted integer column before
restarting. Both earlier descriptors remained available for replay. The
mirror exposed nulls for existing rows and DDL left the publication receipt,
replay floor, slot feedback and commit count unchanged. After catch-up the
fixture appended boolean and bigint columns while running and checked live
inserts, updates, deletes and full row equality.

Rollback discarded the DDL and history entry. Defaults, a required column,
a date column outside the initial subset, rename, drop and a same-type
rewrite using `upper(note)` were refused. The journaled mirror continued
publishing after native cleanup. Each project cleaned up successfully.

The fresh development archive came from a modified checkout at
`d8c1bfd4a9bd7d03ceb0924c4f360661f6350b9d`. Its SHA-256 was
`bc81c7e84d4a6fd3ed150babe7d7563498a0cb0556bb89e31220abcf303954c7`.
The generated extension SQL SHA-256 was
`3282b3f140d3a369229b235a1e9427749630c7c3cdb69db0ce6511b1ac8fd883`.
The stock PostgreSQL 18.7 image and upstream revision match the
[stock lifecycle report](stock-pg-lake.md). The PostgreSQL 18.6 ordered
projection image ID was
`sha256:abc7eef7530112fb537c99e683a3e102e48c6ec4ac9f7dce49584c6e24f1549b`.

| Fixture | Checks | Local project under `.qualification/` | results.json SHA-256 |
| --- | ---: | --- | --- |
| Stock additive | 45 | `lake-push-probe-20261231-145417-59a60f38` | `49102c6970a285b5354cb0c040e19b3b376c6cbd94126b3cb540f61a544072d8` |
| Ordered projection additive | 34 | `lake-push-probe-20261231-145421-edfd54b6` | `17db07e6dce7ba96bd9bb961076a9eacb8bfb4128bcd86665174c7396eb753a3` |
| Ordered projection private stopped cutover | 42 | `lake-push-probe-20261231-145424-f9801710` | `4ea05d2a42865c5f55ea3bfa015406ebb1c58c304d2f1869f6cc1a8b8438445f` |

Use `make test-installed-schema` for the ordered projection checks. Add
`--additive` to the [stock fixture command](stock-pg-lake.md#repeat-the-local-test)
for the stock comparison. These checks cover one source table on the
ordinary bounded worker. Concurrent migrations, storage failure during DDL,
crash recovery around DDL commit, streamed replay and hosted deployments
remain unqualified.

## Typed additions and streamed replay

On December 31, 2026 the [installed additive test](../../tests/local_iceberg/managed_schema_additive.py)
extended the earlier four-type rehearsal to the native bootstrap type list.
The source owner appended twelve columns together. The fixture verified
type OIDs and modifiers, inserts and updates, and exact heap and mirror
equality on both local runtimes. Values included a 38-digit decimal,
millisecond and microsecond timestamps, binary data with a zero byte,
UUID, JSONB, fixed and variable length strings, date, floats and smallint.
The fixture rejected unsupported numeric bounds, arrays, JSON and a
non-default collation. The [guide](../guides/managed-direct.md#add-nullable-columns-in-development)
lists the development subset.

The [private streaming fixture](../../tests/local_iceberg/managed_schema_stream.py)
queued two 1,024-row inserts separated by a nullable numeric and varchar
append. Each insert took five chunks. After publishing the first insert
the worker exited before feedback. The receipt reached `0/28444C8` while
the replay floor and confirmed flush stayed at `0/270D338`. The mirror
contained the first batch with null additions and no second batch. The
replacement worker brought all three positions to `0/296EE90`. The two
commits produced two publications and the mirror matched the heap exactly.
The test grants the streaming functions directly and holds back the
launcher. This leaves automatic dispatch during DDL and interleaved
schema changes within an open streamed transaction untested.

These tests used a new Linux ARM64 development archive from
`d8c1bfd4a9bd7d03ceb0924c4f360661f6350b9d-dirty`, SHA-256
`c4193a77bda42088cc3224947fa155e27ddd97391d6b3c4457de4bf8a0874544`.
The generated extension SQL SHA-256 was
`8e5340cedeb1d3ea551ff3f93fa8b984c02a5c85c6fc0836307ee1d9e83e5c9c`.
The stock 18.7 and ordered projection 18.6 images match the
[previous additive run](#automatic-nullable-additions). Each project
cleaned up successfully. Raw results remain local under `.qualification/`.

| Fixture | Checks | Project | results.json SHA-256 |
| --- | ---: | --- | --- |
| Stock typed additions | 57 | `lake-push-probe-20261231-145803-78946541` | `7f03e8f2831cdbca6ebb5dd08677eecafab64a3d28153a424815a69e013899cf` |
| Ordered projection typed additions | 42 | `lake-push-probe-20261231-145754-c1a5ebfa` | `0f61be5807d71aa1be94382dc53fe740ac05c6e64e377b56abb6c6baaabfb63e` |
| Ordered projection streamed replay | 28 | `lake-push-probe-20261231-145821-ce7d5f37` | `5f76f4b38b001995eb73bc4cee15f731822099e989b55d08ba1ad828ef9bc16e` |
| [Contention and outage](schema-contention.md) | 43 | `lake-push-probe-20261231-150045-e3ab00dd` | `8d3b7069b489df878fc4140e7c63afe8929d27cc7d1f47c001a8a4de30ae9bd0` |
