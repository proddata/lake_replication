# Isolated direct lifecycle tests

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

The test uses disposable heap tables and a schema. It covers PostgreSQL snapshot lifetime, separately from native generation fencing, chunk metadata, object storage, activation and WAL feedback. The current managed worker keeps the exporter and copier in the same process. A future independent keeper must keep the exporter idle, avoid a liveness query on that connection, and bind replacement copiers to the same authorized attempt while keeping the source guard and retained WAL history valid.

## Managed snapshot reservation

Run `python3 tests/direct_management/native_snapshot_reservation.py CONNECTION` against an empty database in a disposable PostgreSQL 18 cluster with logical WAL, two free slots and two senders. Use a superuser libpq keyword/value connection string. The fixture installs the reservation SQL with minimal controller tables and checks that a different copier, replacement source guard transaction, incorrect export position or terminated exporter cannot use the reservation. The installed snapshot-budget fixture exercises the authenticated worker and Iceberg activation path.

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

Use the same disposable PostgreSQL 18 runtime. An independent import of the original snapshot reads ordered keyset pages alongside staged heap pages. At most two pages are compared at once. The fixture rejects missing and extra rows, equal-count key substitution, and changed values. It keeps the attempt fence while comparing and leaves retained slot feedback fixed. [Managed copy design](../../docs/design/native-resumable-copy.md#chunk-staging-and-exact-coverage)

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

The fixture stages the verified snapshot rows in a private Iceberg relation and moves that relation into the reserved namespace in the same transaction as target binding and a private activation receipt. It checks rollback visibility, reader access, exact original rows after concurrent source changes, and recovery of a committed activation after discarding the reply. The installed subscription stays stopped and its retained slot position remains fixed. Catalog cleanup of an abandoned Iceberg target is checked separately. Physical object reclamation and the managed CDC handoff require their own qualification. [Local evidence](../../docs/evidence/2026-12-20-native-snapshot-iceberg-activation.json)

With `--managed-cdc`, run on the disposable database host as the PostgreSQL OS account with loopback trust. The private installer bridge writes the real managed mapping and initial receipt in the same activation transaction. Normal ENABLE then exercises CDC against the original retained slot. The fixture requires two retained commits and one new commit, exact final rows and durable feedback. Production resumable activation still requires a managed keeper, scalable verification and authenticated control. [Managed copy design](../../docs/design/native-resumable-copy.md#atomic-activation-and-wal-handoff)

## Schema change boundary

Run `python3 tests/direct_management/native_schema_boundary.py CONNECTION` against a disposable PostgreSQL 18 cluster with logical WAL and replication slot privileges. The fixture uses a private cooperative writer fence and decodes a transactional marker through a temporary pgoutput slot. It compares the decoded commit-end LSN with the preceding source commit and verifies that peeking preserves slot confirmation. It also checks the conflict between a hard source writer lock and the publisher's catalog lock. The fixture does not change a managed mapping or apply Iceberg DDL.

## Managed resumable initial copy through private stage

Use a disposable database with a fresh feature-branch archive installed on PostgreSQL 18, the pg_lake and pg_extension_base prerequisites, logical WAL, three free logical slots and two free senders. Loopback trust is required for the generated worker logins. The fixture connects as a superuser and deregisters the lake_replication launcher in this database. Drop the database after the run.

~~~sh
python3 tests/direct_management/managed_resumable_copy.py 'host=127.0.0.1 dbname=copy_fixture user=postgres'
~~~

The fixture registers two native subscriptions through CREATE SUBSCRIPTION, provisions their retained slots and uses the installed managed worker preparation and fencing. It explicitly grants the internal worker operations to the generated logins. It checks shared snapshot admission, copy before and after copier death, backend-bound attachment replacement, exact snapshot rows after source writes, guard and exporter loss, generation change and private stage cleanup. It checks retained slot feedback and the absence of mirror tables and activation receipts throughout. The controller uses a separate repeatable-read source connection and a read-committed staging connection with synchronous commit enabled.
