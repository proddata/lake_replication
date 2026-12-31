# Isolated direct lifecycle tests

## Fast PostgreSQL checks

Run `make test-postgres-fast` as an unprivileged user with PostgreSQL 18
server and client binaries installed. Set `PG_CONFIG` to the full path of
the matching pg_config when multiple versions are installed. The runner
creates a temporary cluster in a private directory using only a local Unix
socket and a separate database for each fixture. It stops the server and
removes its files after the run. It never uses an existing server. The
reservation case restarts that private primary during a live export. It
checks that the keeper is invalidated, its capacity is released exactly
once and the persistent slot retains its original positions.

To test just the keeper and verification code, run
`python3 tests/direct_management/fast_postgres.py snapshot_keeper snapshot_page_coverage snapshot_reservation`.
The fixtures use heap tables, logical slots and small batches. Iceberg
activation and packaged worker tests run separately.

Run `python3 tests/direct_management/fast_postgres.py stream_publication`
to check the rendered streaming functions, generation fences, incomplete
transaction rollback and replay-floor rules against a heap mirror with a
test worker identity check. The separate `make test-installed-streaming`
fixture uses the installed worker, real scoped grants, pgoutput and local
Iceberg. It holds back supervisor dispatch during the private streaming test.
The `stream_publication` case also checks predecessor authorization against
obsolete, current and mismatched generation records. Use
`make test-installed-stream-crash` for actual supervisor dispatch under
private grants and `make test-installed-stream-pressure` for refusal and
replay with a changed extent. On disposable Docker filesystems with less
than 1 TiB available, `python3 tests/local_iceberg/managed_stream_pressure.py --check-headroom`
also tests a free-space floor above available capacity without filling the disk.
Run `make test-installed-stream-shared` to check two distinct publications,
aggregate charging, monitor warnings and automatic retry on one spill root.

## Lifecycle model

The [N4 ownership model](ownership.sql) checks constraints in one transaction. The [N9 concurrency fixture](lifecycle.py) creates private [control tables and functions](lifecycle.sql) in a disposable PostgreSQL 18 cluster. Use a fresh container. This fixture leaves two login roles and a schema in the container until removal.

~~~sh
set -eu
container=$(docker run --rm -d --network none -e POSTGRES_HOST_AUTH_METHOD=trust postgres:18.7-bookworm)
trap 'docker stop "$container" >/dev/null' EXIT
for attempt in $(seq 1 60); do
    docker exec "$container" pg_isready -h 127.0.0.1 -U postgres >/dev/null && break
    sleep 1
done
docker exec -i "$container" psql -X -v ON_ERROR_STOP=1 -U postgres < tests/direct_management/ownership.sql
python3 tests/direct_management/lifecycle.py "$container"
~~~

The harness observes the blocker PID before releasing an in-flight publication. Independent non-superuser sessions exercise service and launch locking in [the existing order](../../migrations/0028_initial_copy_leases.sql). The fixture assumes a trusted worker domain. Generation checks reject stale requests but do not authenticate a supervisor lease. A heap effect ledger models a transactional write. Actual Iceberg commits, replay authorization, slot retention, worker launch, credential rotation, upgrades and drop cleanup remain untested. No fixture object is installed by the extension.

## Native stop and restart fixture

Run python3 tests/local_iceberg/direct_native_lifecycle.py with the pinned local Iceberg runtime and storage images. The fixture installs native.sql after the ordinary direct bootstrap. It blocks a real publisher on the stream row, proves the stop session waits on the generation lock, then releases publication and checks that stop preserves the committed progress. A stopped generation and a stale generation cannot write the retained transaction. The next generation publishes it and catches up on feedback.

The fixture also installs worker_grants.sql. The worker uses separate non-superuser source and sink logins. The sink generation is bound to its authenticated login through a table owned by the controller. The privileged publication wrapper checks the login before acquiring the generation lock. Denial checks cover direct writes, unfenced apply, lifecycle transitions and an unbound login supplying a forged session setting.

This is a single-stream fixture. The wrapper owner is the prototype superuser. The sink can read the control columns needed by the existing worker, including the control-system functions granted in the fixture. Per-subscription lookup APIs, dedicated function ownership and controller-managed sender reaping remain open.

## Two native streams in one database

Run python3 tests/local_iceberg/direct_scoped.py on a local Iceberg image built with the current experimental worker. The fixture provisions two empty mirrors, two slots and two control schemas. Each stream has its own generation logins, progress and advisory lock. An administrator reserves each target and slot in the fixture registry. Workers select the control schema through LAKE_DIRECT_CONTROL_SCHEMA. Database grants enforce access to that schema. The test controller fences one stream, disables its old sink and source logins, waits for the exact slot sender and worker to exit, then restores source admission and starts the new generation. The second stream can publish while the first is stopped.

The controller is fixture code. The packaged supervisor has no direct launch entry. The test assumes an isolated trusted administrator, pre-provisioned empty tables and ordinary WAL. Source REPLICATION roles are database credentials with PostgreSQL-wide replication capabilities. A scoped sink login remains necessary even with per-stream schemas. Automatic restart after sink failure, shared subscription metadata, credential provisioning, and snapshot bootstrap remain open.

## Controller drop fixture

Run `python3 tests/direct_management/drop_check.py` with the same pinned images as the two-stream fixture. It verifies that the controller rejects drop while a stream is running and rejects a stale generation after stop. The stopped stream's login cannot publish. The controller removes the inactive slot and its control schema, releases the target claim, and verifies exact mirror contents before and after the other stream publishes another transaction.

The test owns both slots and control schemas. Slot removal can take effect independently of SQL rollback, so the controller keeps the claim until control cleanup commits and accepts a missing slot during a cleanup retry. Worker roles remain in the disposable database. Packaged subscription drop and recovery after interrupted cleanup require separate qualification.

## Logical snapshot exporter lifetime

Use a disposable PostgreSQL 18 primary with `wal_level=logical`, two free replication slots, one available WAL sender and a superuser connection. Supply a libpq keyword/value connection string and use the normal libpq password file if needed.

~~~sh
python3 tests/direct_management/native_snapshot_exporter.py 'host=127.0.0.1 dbname=copy_fixture user=postgres'
~~~

The fixture uses the same temporary logical-slot export command as managed bootstrap. One copier commits a heap staging chunk and loses its backend during the next chunk. A replacement copier imports the same snapshot while the exporter stays idle. The test updates and inserts source rows between those operations, so importing a new snapshot would be observable. It then terminates the exporter, verifies that a new import is refused, and verifies that the already-imported transaction can still read its original view. The persistent slot retains its original position throughout.

The test uses disposable heap tables and a schema. It covers PostgreSQL snapshot lifetime, separately from native generation fencing, chunk metadata, object storage, activation and WAL feedback. The private managed keeper keeps the exporter idle and holds the source guard in a separate session while replacing a failed copier backend within the initializer process. [Installed worker handoff](#installed-worker-keeper-handoff)

## Managed snapshot reservation

Run `python3 tests/direct_management/native_snapshot_reservation.py CONNECTION` against an empty database in a disposable PostgreSQL 18 cluster with logical WAL, two free slots and two senders. Use a superuser libpq keyword/value connection string and isolated socket trust for the generated outsider login. The standalone command never restarts the server. The fixture installs the reservation SQL with minimal controller tables and checks that a different copier, replacement source guard transaction, incorrect export position or terminated exporter cannot use the reservation. The installed snapshot-budget fixture exercises the authenticated worker and Iceberg activation path.

## Private snapshot chunks

With the same disposable PostgreSQL 18 prerequisites, run:

~~~sh
python3 tests/direct_management/native_snapshot_chunks.py 'host=127.0.0.1 dbname=copy_fixture user=postgres'
~~~

The experiment reads two-row pages ordered by one bigint primary key from a logical-slot snapshot. It covers negative keys, bigint extrema, gaps, and an empty terminal page. A separate READ COMMITTED transaction writes the staging rows, receipt and next boundary together. The fixture discards the first writer's command output and reads the committed receipt from a fresh connection to resume. It also rolls back a staged page and verifies that both the rows and receipt disappear. Duplicate receipts, stale boundaries and out-of-range payloads fail, while the retained slot's position stays fixed.

The fixture owns its schema and both slot names. The SQL staging function has no final-mirror or WAL feedback operation. Its trusted Python caller imports the original snapshot and reads each page from that connection. The staging transaction can establish current attempt and boundary ownership. It cannot certify which snapshot a separate connection imported, that a submitted page contains every matching source row, or that the exporter and source guard are still live. Activation and any shipped copier takeover require those checks and remain separate from this experiment.

## Independent snapshot keeper

~~~sh
python3 tests/direct_management/native_snapshot_keeper.py 'host=127.0.0.1 dbname=copy_fixture user=postgres'
~~~

The private supervisor owns the idle walsender and a separate DDL guard transaction. It kills a copier subprocess after the first durable page, reads the boundary from a fresh connection, and starts a replacement on the same export. Source updates and inserts between the copiers make an accidental epoch change visible. Three runs then make a page available from an already-imported snapshot and inject generation change, guard loss, or exporter loss before staging it. The private staging transaction records invalidation and refuses the page. Existing staged rows and the retained slot remain unchanged.

The supervisor trusts its own scoped child to import the recorded snapshot and return complete pages. The SQL checks bind the recorded backend starts, exact guard lock transaction and retained history to the attempt. The supervisor keeps the walsender idle and does not infer valid MVCC import from its PID alone. This fixture has no final-mirror activation or WAL feedback operation. Platform requirements match the logical snapshot exporter fixture above.

## Authenticated copier replacement

~~~sh
python3 tests/direct_management/native_snapshot_copier_claim.py 'host=127.0.0.1 dbname=copy_fixture user=postgres'
~~~

Use a disposable cluster with the same logical WAL setup and trust authentication for the fixture's generated logins. The controller binds the copy attempt and generation to the authenticated copier login and exact PostgreSQL backend. Replacement serializes with in-flight staging and resumes at the committed boundary on the original snapshot. The test rejects stale attachments and other sessions, checks rollback and exact rows, and verifies cleanup without advancing the retained slot. The separate source reader is trusted to import the original snapshot and return complete pages.

## Bounded verification of staged rows

~~~sh
python3 tests/direct_management/native_snapshot_page_coverage.py 'host=127.0.0.1 dbname=copy_fixture user=postgres'
~~~

Use the same disposable PostgreSQL 18 runtime. An independent import of the original snapshot reads ordered keyset pages alongside staged heap pages. At most two pages are compared at once. The fixture rejects missing and extra rows, equal-count key substitution, and changed values. It seals the stage, records per-page verification receipts and resumes from the last verified key in a fresh session. Retained slot feedback stays fixed. [Managed copy design](../../docs/design/native-resumable-copy.md#chunk-staging-and-exact-coverage)

## Keeper-owned admission and reconciliation

~~~sh
python3 tests/direct_management/native_snapshot_keeper_admission.py 'host=127.0.0.1 dbname=copy_fixture user=postgres'
~~~

Use a disposable PostgreSQL 18 primary with three free logical slots, two free senders and trust authentication for the generated worker. The fixture charges the attempt while its keeper lives, releases a dead copier's attachment, and lets an authenticated replacement resume the original copy. Exporter loss or generation change fences staging while holding capacity until scoped cleanup commits. The contender exports before its admission check so the fixture can compare two live keeper identities. The managed design admits the attempt before export. [Managed copy design](../../docs/design/native-resumable-copy.md#liveness-and-cleanup)

## Atomic activation of a bounded heap copy

~~~sh
python3 tests/direct_management/native_snapshot_activation.py 'host=127.0.0.1 dbname=copy_fixture user=postgres'
~~~

The fixture uses an independent import of the original snapshot to obtain exact key and value coverage for up to 32 rows. It checks the current keeper and contiguous durable chunk receipts before creating a private heap mirror and writing its activation receipt in a single transaction. Fault cases include a missing terminal receipt, an early terminal receipt, a broken boundary chain, incorrect staged contents, and abort after both final writes. A fresh session resolves a modeled lost commit response from the durable receipt and verifies the full mirror. The retained slot is never consumed or advanced.

The supervisor is trusted to obtain and record the witness from the original export. The bounded heap model does not establish Iceberg ownership, file cleanup, production reader routing or WAL acknowledgement. An Iceberg adaptation needs target-namespace fencing and a separate publication-and-feedback qualification on the exact runtime. Platform requirements match the logical snapshot exporter fixture above.

## Atomic activation of a bounded local Iceberg copy

Run the following as an administrator against a disposable PostgreSQL 18 primary with the pinned pg_lake runtime, the fresh lake_replication extension, logical WAL, two free slots, a free logical sender and writable local-catalog Iceberg storage. The fixture needs TCP loopback access through trust or a server-accessible libpq password file.

~~~sh
python3 tests/direct_management/native_snapshot_iceberg_activation.py 'host=127.0.0.1 dbname=capture user=postgres'
~~~

The fixture now checks the sealed Iceberg stage against bounded pages of the original snapshot and requires a terminal verification receipt. It moves that relation into the reserved namespace in the same transaction as target binding and a private activation receipt. It checks rollback visibility, reader access, exact original rows after concurrent source changes, and recovery of a committed activation after discarding the reply. In the default fixture the installed subscription stays stopped and its retained slot position remains fixed. Catalog cleanup of an abandoned Iceberg target is checked separately. Physical object reclamation and the managed CDC handoff require their own qualification. The [earlier activation evidence](../../docs/evidence/2026-12-20-native-snapshot-iceberg-activation.json) predates the page verification changes. See the [M4 development checks](../../docs/qualification/m4-development.md) for the revised installed fixture.

With `--managed-cdc`, run on the disposable database host as the PostgreSQL OS account with loopback trust. The private installer bridge writes the real managed mapping and initial receipt in the same activation transaction. Normal ENABLE then exercises CDC against the original retained slot. A deferred receipt trigger pauses the first publication before commit. An independent session checks that the original rows and receipt remain visible and slot feedback has not passed the snapshot boundary. The controller terminates the blocked publisher and checks the same invariants on the replacement backend before releasing it. After release the fixture requires strictly advancing WAL positions for two retained commits and one new commit, exact final rows and converged feedback. [Managed copy design](../../docs/design/native-resumable-copy.md#atomic-activation-and-wal-handoff)

Run the installed keeper fixture as the PostgreSQL OS user on the same kind of disposable primary in a database with no subscriptions.

~~~sh
python3 tests/direct_management/native_snapshot_installed_activation.py 'host=127.0.0.1 dbname=capture user=postgres'
~~~

The fixture uses private controller calls to reserve a keeper and stage the first page. It terminates the copier backend and reattaches with a new epoch. The replacement reads the committed key from PostgreSQL and imports the original snapshot. Separate readers verify both pages including terminal exhaustion. The fixture then materializes the Iceberg target through the installed activation function. It checks rollback visibility, reads the committed activation receipt from a fresh observation after discarding the commit reply, and verifies that keeper release preserves the receipt and retained slot positions. The JSON output includes the staged and verified chunk, row and byte counts, the activation and managed receipts, the exact Iceberg rows and retained slot observations. The installed snapshot handoff probe records and checks those fields. After the owner rechecks the activation receipt and releases the launcher lock, the installed worker must replay three retained commits and publish another commit on the same generation and target. The fixture requires Python assertions and refuses optimized Python. The installed handoff probe also runs this fixture with `--automatic`. It releases the launcher while the keeper is live and observes two preparation polls with unchanged slot feedback. It then closes the keeper connections and checks that the supervisor cleans up, verifies the activation, replays the three commits and resumes in a new generation after DISABLE and ENABLE. Keeper creation and copier replacement still use the fixture controller.

The installed handoff also runs `native_snapshot_installed_activation.py`
with `--abandon`. It loses the exporter after one committed page, checks
that the original guard retains the reservation, then holds a reader lock
on the stage while the supervisor retries cleanup. After releasing the
reader, the fixture requires a fresh bounded snapshot of the current source,
continued CDC and an unchanged retained-slot statistics reset timestamp.
The timestamp is a test observation in the isolated cluster. The fixture
resets it explicitly and requires administrator access.

### Installed worker keeper handoff

Run against the same disposable installed primary and empty database as the
controller fixture, using the PostgreSQL OS account and loopback trust.

~~~sh
python3 tests/direct_management/native_snapshot_installed_activation.py \
  'host=127.0.0.1 dbname=capture user=postgres' --worker
~~~

The fixture installs a private two-row page selector and scoped controller
grants for the registered worker. A trigger blocks the copier while staging
its second page. After checking the committed first page, unchanged slot
feedback and absent mirror, the fixture commits a source change and
terminates the copier backend. The installed initializer reattaches at epoch
two and resumes from key zero under the original keeper. The fixture checks
that terminating the verifier reader during page one leads to a different
reader on page two. A three-second delay during activation exercises the
registration lock retry. The fixture checks both receipts, exact exported
rows and activation at the original snapshot
boundary. After keeper cleanup and dispatch verification, CDC replays the
retained transaction and publishes another transaction on the same target,
slot and generation. [Installed handoff probe](../local_iceberg/managed_snapshot_handoff.py)

Use `--initializer-crash` in a fresh disposable database on Linux with
procfs and pidfd support. This variant identifies the initializer by its
launch environment and parent, then sends SIGKILL while page two is blocked.
It checks cleanup of the old attempt, unchanged retained slot feedback,
a fresh snapshot containing the intervening changes and one subsequent
CDC publication. The installed handoff probe also runs `--activation-crash`. That case
blocks the receipt trigger after the Iceberg write, checks that no target
or receipt is visible, kills the initializer and verifies cleanup followed by
fresh activation under the same supervisor.

The installed probe also runs `--supervisor-crash`. It holds the startup
advisory lock until it observes two attempts on the same native supervisor
connection. During activation the fixture signals only the supervisor and
checks that its initializer exits. A replacement supervisor must activate a
fresh export on the same generation and retained slot without a PostgreSQL
restart.

Run `make test-installed-snapshot-delegated` only in the disposable
installed environment. The provider fixture creates the role binding and
temporarily adds one SCRAM rule for a new source login on database
loopback. It restores the original HBA file on exit. The separate
non-superuser operator issues CREATE, DISABLE, ENABLE and DROP. Checks
cover missing and changed bindings, direct helper denial and transaction
restrictions. The runner needs provider privileges for this fixture setup.

Run `make test-installed-snapshot-selfservice` in the disposable installed
environment to exercise SQL-managed native worker credentials. The fixture
temporarily configures loopback SCRAM for separate source and worker logins and
restores HBA on exit. A non-superuser `lake_replication_admin` login creates
its dedicated worker, provisions the password through SQL and registers the
resumable subscription without a credential file or provider binding. The
fixture checks rejection without direct ADMIN OPTION and inspects the supervisor
and native workers on Linux for passwords in arguments and environment. It
checks exact mirror rows after activation and CDC across disable and enable,
then verifies subscription cleanup and credential removal. [Fixture](native_snapshot_selfservice.py)

Run `make test-installed-trusted-admin` only in the disposable PostgreSQL 18
development fixture. It copies the packaged SQL and a test control file into
a root-owned directory inside the container. Temporary role settings expose
the trusted control copy to two fixture logins. Database CREATE alone must
fail. The administrator installs the pinned version, manages the subscription
and verifies refusal of removal with running or stopped subscriptions and
pending slot or spill cleanup. Clean removal preserves mirror data and
cluster roles. The stock control file stays unchanged.
The fixture does not run against candidate images. See the
[rehearsal and limitations](../../docs/qualification/m4-development.md#trusted-installation-rehearsal).

Run `make test-installed-trusted-spill` to exercise provider-configured
streaming with a non-superuser extension owner. A terminated capture leaves a
spill claim. The fixture holds the claim lock through a cleanup attempt,
then verifies reclamation, journaled publication and clean extension removal.

For the PostgreSQL metadata rehearsal, set `LAKE_MANAGED_NATIVE_ARCHIVE`
and `PUSH_PG_LAKE_IMAGE` to the local archive and PostgreSQL 18 fixture
image and run `make test-development-upgrade`. Keep the archive's adjacent
`.sha256` file. This [offline runner](../local_iceberg/development_upgrade.sh)
adds two source-generated SQL scripts inside a temporary container and uses
a heap target. It does not add an upgrade path to the distribution.

Run `make test-installed-snapshot-optin` to exercise the managed CREATE
path on an installed development archive. The launcher provisions the
slot and control schema. The test uses the registered worker to check
scoped calls and denial of direct controller access. It compares both
mirrors after initial activation, after a cross-table transaction and after
disable, a second transaction and enable. The other handoff fixtures use
test-specific selectors, controller grants and fault injection.

Run `make test-installed-snapshot-multi` in the installed fixture environment
for the two-table case. The worker uses one export for both tables. The test
kills the copier after it finishes the first table and commits one page of
the second. A deferred trigger pauses activation while a separate session
checks that neither mirror nor its control state is visible. The test checks
the two receipt chains, shared WAL boundary, removal of both staging heaps
and two cross-table CDC commits. The PostgreSQL reservation fixture covers
shared row and byte limits, missing receipts and a lock on the second stage.

Run `make test-installed-snapshot-typed` to check an integer primary key
at both signed limits and nullable boolean, smallint, integer and text
columns. A retained transaction changes a key from the first page during
the copy. The test checks the original rows inside activation and compares
the mirror with expected rows after each of two CDC commits.

Run `make test-installed-snapshot-mixed` for a shared export with an empty
heap, three smallint keys and 131,073 bigint keys. The large copy pauses
after 32 pages for a transaction that touches all three heaps. The test
checks terminal pages, WAL feedback, atomic activation, cleanup and exact
mirror values after retained and subsequent changes.

Run `make test-installed-snapshot-fanout` for the 32-heap boundary. The
copier pauses before committing the last heap. The fixture checks visibility,
slot feedback, exact original rows, the retained transaction and a new
commit on every heap. Both this and the mixed case compare administrator
input measurement with the activated row and byte totals. The PostgreSQL
reservation fixture also submits 33 heaps and verifies clean rejection.

Use `make test-installed-snapshot-retry` separately to exercise all eight
backoff delays. A fixture selector fails the first eight starts. On the
ninth, a fixture wrapper commits the real activation but returns an invalid
target OID. The initializer exits unsuccessfully. The supervisor must
reconcile the durable receipt and dispatch CDC on the same generation.

Run `make test-installed-snapshot-large` with the same archive and fixture
environment to exercise `--large-worker` separately. The private keeper
copies 250,000 rows with exactly 128 MiB of encoded input. The fixture
terminates the copier during page 129 and checks the committed prefix,
the original attempt and boundary, and the replacement epoch. While paused,
one transaction updates a staged row and an unstaged row, inserts a row and
deletes another. An activation trigger compares the initial mirror to the
original generated values. Eight transactions during staging and twelve
during verification each reverse the notes of 128 different keys. The fixture compares source and mirror in SQL
after replay and again after a new CDC insert. Only compact counters and
identities return to the test harness.

Use `make test-installed-snapshot-varied` for the same schedule with
deterministic base64 notes in place of repeated padding. Each large case
compresses the first 1,024 notes with zlib at level six to check the input
profile before dispatch. This sample measures source text compressibility
independently of the Iceberg file format.

The large case samples the PostgreSQL container's cgroup v2 memory,
the slot's retained WAL distance and default tablespace temporary files
from dispatch through activation and release. It also records database
temporary file counter deltas. The in-transaction observer contributes
to the measurements. The two later full-table comparisons run outside
the sample window.

The manual installed activation case requires unset filesystem and keeper
WAL limits. It raises each limit violation in a disposable database during
staging, verification or the final activation check. A refusal must leave the
mirror invisible and feedback unchanged. The controller retries with the
same live export once the test clears the pressure.

## Schema change boundary

Run `python3 tests/direct_management/native_schema_boundary.py CONNECTION` against a disposable PostgreSQL 18 cluster with logical WAL and replication slot privileges. The fixture uses a private cooperative writer fence and decodes a transactional marker through a temporary pgoutput slot. It compares the decoded commit-end LSN with the preceding source commit and verifies that peeking preserves slot confirmation. It also checks the conflict between a hard source writer lock and the publisher's catalog lock. The fixture does not change a managed mapping or apply Iceberg DDL.

## Managed installation and local source credentials

The [admin_capacity fixture](native_admin_capacity.py) runs the packaged
administrator report with a live WAL sender and a temporary physical slot.
It checks both counts as an ordinary login on the private test cluster.

The `shared_role_preflight` fixture in [fast_postgres.py](fast_postgres.py)
exercises the packaged installer against PostgreSQL roles, dependency
ownership, schema privileges and default grants. It also pauses the
trusted script before authorization, commits a provider revoke and checks
rollback followed by successful retry after re-grant. The installed
[administrator fixture](native_snapshot_selfservice.py) uses
`--trusted-install` for the role-scoped control overlay and `lake_local`
SCRAM rotation. It checks the extension data dump for both generated
passwords. The ordinary administrator case retains inline connection
coverage. See [local results and limits](../../docs/qualification/m4-development.md#local-source-credentials-and-journal-recovery).
