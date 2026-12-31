# Managed resumable initial copy

The bounded bootstrap in candidate 829bffc admits one copy backend, its independent source DDL guard transaction and its logical exporter before export. It imports the snapshot into one repeatable-read transaction, creates the mirrors and stream receipt, binds the target OIDs, sets the initial replay floor and deletes the reservation in that transaction. The worker keeps the original exporter idle. A retry reconciles durable activation before starting another attempt, and the controller owns the persistent slot throughout. See [the publication contract](direct-publication.md) and the [bounded initializer](../../worker/src/direct_init.rs).

Private keeper admission, copier attachment, independent verification and Iceberg activation share the durable heap staging and progress path. Fresh development installations default to bounded bootstrap. An authorized operator can select resumable copy at native subscription creation with `lake_snapshot_mode = 'resumable'`. The installed `--worker` handoff terminated the copier after one page committed, observed a replacement resume the original snapshot, and verified retained and new CDC on the same target and generation. [Direct management fixtures](../../tests/direct_management/README.md#independent-snapshot-keeper)

## Selection and trust

The administrator can [measure keeper input](../guides/managed-direct.md)
before registration. The check uses the admission descriptor, reads rows
with caller privileges and counts the JSONB text that staging would receive.
For nonempty pages the two array brackets and two bytes per separator add
two bytes per row. An empty table contributes one two-byte terminal array.
This check neither reserves resources nor changes the selected bootstrap.

Resumable mode requires a trusted, dedicated worker login. The controller
accepts the snapshot name and verification rows from that login. An independent
connection detects copy errors but a compromised worker could submit matching
incorrect values. Limit access to the login and its credentials.

CREATE records the selection in the registration transaction before launcher
dispatch, checks the target namespace OID and rejects unsupported source
layouts. The control installer creates a 1,024-row selector and nine scoped
functions for the registered worker. Each controller and copier wrapper
checks its fixed subscription ID and invokes `assert_native_worker` for the
session login and current generation. The underlying functions remain
private. The resumable branch omits the bounded bootstrap wrapper. Drop
removes the control schema and its grants. The selected mode remains visible
in `native_subscription_status` across disable and enable.

### Administrator and operator authorization

On a fresh development installation, a trusted `lake_replication_admin` login
can register a native worker using SQL-managed credentials. The administrator
needs direct ADMIN OPTION on the dedicated worker role and ownership rights on
the publication, source tables and target schema. Registration binds the
credential owner and worker by OID. The launcher reads the worker login and
password from private runtime state and sends them over a pipe for the
registered generation. The worker password is provisioned separately before
registration and must be provisioned again after a logical restore.
[Database administrator workflow](../guides/managed-direct.md#database-administrator-workflow)

For a restricted `lake_replication_native_operator` login, the provider binds
the operator to a worker, source login, publication, target namespace and
credential file. The binding uses local object OIDs and must be provisioned
again after a restore. [Restricted operator workflow](../guides/managed-direct.md#restricted-operator-workflow)

The utility hook performs source discovery under invoker rights. It
authorizes one specific metadata operation per internal call and clears
the backend-local authorization on success or failure. Direct SQL calls
to the privileged helpers lack that authorization. Registration and
source credential storage share one transaction. Lifecycle calls check the
session login and original database identity. The restricted operator path also
checks the current provider binding. DROP requires a top-level statement.
Worker logins receive scoped runtime grants during registration.

## Attempt and attachments

The managed initializer detects a `keeper_page_size()` function in the subscription's control schema. The function and schema must share the privileged owner of the `lake_replication` schema recorded as an extension member. Test fixtures can select smaller pages from 1 to 1,024 rows. The initializer requires the full registered set of eligible heaps and an existing retained slot. It keeps the guard, exporter and controller connections open while the copier and its snapshot reader use separate sessions. On an I/O error during copying, the controller can replace the copier and reader up to twice, attaching a new epoch and reading the durable boundary before staging continues. This recovery depends on the original initializer process and keeper sessions staying alive. [Keeper implementation](../../worker/src/native_keeper.rs)

During verification the controller can replace a disconnected read-only snapshot reader up to twice. It reads committed verification progress again before importing the same live export. Control connection errors, invalid snapshots and server or protocol errors end the attempt. Copier and reader sessions request PostgreSQL client connection checks every 100 ms so a busy backend can notice initializer loss.

If the initializer dies before activation, the supervisor waits for keeper cleanup. A replacement initializer must obtain a fresh export and recopy from the beginning. Rows committed during the partial copy can now belong to the replacement snapshot. The retained slot stays in place.

A native supervisor acquires a subscription advisory lock before starting children. After a supervisor dies, PostgreSQL may still be closing its session. If PostgreSQL explicitly reports the lock busy, native startup retries on the same connection with up to twenty 250 ms delays. A transport error or unexpected result ends the attempt. A successful lock acquisition ends polling immediately because PostgreSQL session locks are reentrant. Journaled startup retains its single attempt.

Bootstrap control queries retry lock contention only after PostgreSQL reports SQLSTATE `55P03` and an idle connection. Activation holds the registration lock through the Iceberg write and comparison, so bootstrap allows about 180 seconds of retry delays. Ordinary control queries retain 1.575 seconds of delays. After the last failed initializer exit the supervisor checks admission again. A verified activation allows capture to start even if the initializer lost the commit response.

Both the copier and the verifier read in primary key order. The reader stops encoding at the first row that would take a JSON page over 1 MiB. A key-only lookup detects additional rows when the row limit is reached. A single oversized row fails the attempt. The limit bounds the returned JSON payload, while PostgreSQL still needs memory to encode an individual row. The initializer suppresses database error details from the private copy and activation path because they can contain source values.

The resumable path accepts a registration of 1 to 32 permanent heaps with distinct target names. Each needs a single smallint, integer or bigint primary key and default replica identity. Ordinary columns may use boolean, smallint, integer, bigint or text. Progress and receipts use bigint boundaries for all three key widths. Staging and activation preserve the declared column types. The keeper records the source name, schema, key and column layout at admission. The controller opens the source guard and exporter, records their exact backend starts, guard virtual transaction and configured login identities, and admits the attempt before exporting. It records the returned snapshot name and consistent LSN afterward using a READ COMMITTED control transaction. The exporter remains idle. Observation uses another connection, and import is attempted on the actual read connection before any source view is read.

Store the attempt independently from the copier. The managed keeper now stores one attachment per attempt, with the generation, monotonic attachment epoch, registered worker login, backend PID and start timestamp. The controller's compare-and-swap begins at epoch zero after a live export is recorded. It holds the same reservation and keeper row locks as a copier assertion, after taking the service, launch and registration fences. The assertion requires a current control transaction and authenticates `session_user` and the exact backend before updating keeper health. The reservation stays charged if the copier exits. Its last epoch remains the expected boundary for the next attachment. The focused reservation fixture covers lock contention, a rolled-back handoff, same-login revocation, and replacement after backend death while the original snapshot remains importable. [Reservation fixture](../../tests/direct_management/native_snapshot_reservation.py)

The private progress, stage and receipt functions check the live keeper and authenticated attachment before locking table progress and checking the stage OID. After each attachment change, the copier reads the committed keyset boundary in a current control transaction. Its separate source reader imports the original snapshot. Imported repeatable-read sessions cannot observe later durable checkpoint metadata.

## Chunk staging and exact coverage

For multiple sources, `admit_native_snapshot_keepers` requires the complete guarded source array in ascending OID order. The scalar admission function delegates with a one-element array. Admission reserves one attempt and creates a private staging heap for each source. The copier and verifier each import the same export and process the tables in order. On replacement, the new attachment consults per-source progress and skips completed tables. The copier epoch belongs to the attempt. Page numbers and key boundaries belong to a single table.

The keeper lock serializes staging and protects the combined row and encoded byte totals across tables. Each staging transaction writes rows, advances per-table progress and records the receipt for that ordinal together. The receipt includes the lower bound, last key, row count, encoded byte count, terminal status and copier epoch. Staging requires increasing keys and a strict exclusive lower bound. The initial lower bound is null to cover the full bigint range. The page limits are 1,024 rows and 1 MiB of JSONB text. Private SQL admission defaults to 100,000 rows and 64 MiB when the caller omits the budgets. The managed keeper explicitly requests up to 250,000 rows and 128 MiB. The ordinary initializer retains its 100,000-row and 64 MiB ceilings. Explicit initializer environment limits retain their ordinary range and constrain either path. Admission rejects a request above either private ceiling before reserving the attempt. The counters include the JSONB array framing of each page, including an empty terminal page. An oversized page fails with `53000` before inserting any rows. A replacement sees the original limits and committed totals. These counters measure input. Admission separately accounts for estimated source relation bytes. Actual heap and index space, temporary storage and elapsed time remain separate concerns.

After authenticating the keeper and its retained slot, the controller checks the [configured resource limits](../guides/native-pressure.md) at admission, on each copier or verifier progress check, and on both sides of the activation write. The filesystem checks charge active estimates once per floor, including the current reservation. The optional WAL limit uses the distance from the persistent slot's restart LSN to the current WAL insert LSN. Cluster alerts remain observational.

SQLSTATE `53000` aborts the current operation. The final check can roll back activation after the target and receipt have been written. An installed initializer that exits on refusal loses the export. Reconciliation can still remove the old stage under pressure and a later attempt needs a fresh export. A fixture controller keeping its export alive can retry a refused page after capacity returns. Neither path may advance feedback to relieve pressure.

After an unknown commit, the newly attached copier checks the receipt for that ordinal and retries only if it is absent and current progress still identifies the same boundary. The trusted reader supplies terminal status after exhausting the original snapshot. A terminal page may be empty. The reservation fixture checks that a replacement sees the same stage OID and committed receipt, that copier death rolls back an in-flight page, and that resume stages the exact exported bigint and text values despite concurrent source writes. [Reservation fixture](../../tests/direct_management/native_snapshot_reservation.py)

The controller calls `native_snapshot_verifier_progress` in a current control transaction after staging completes. The first call seals heap writes and records the stage's physical identity. Subsequent calls validate the live keeper and the same stage OID, physical identity and write guard. They return the keeper's snapshot name and consistent LSN, the next receipt ordinal, its exclusive lower key and row count, and its terminal status. Verification uses the keeper's fences independently of the copier attachment.

An independent trusted reader imports that original snapshot on a separate source connection and reads the indicated number of rows in primary-key order. For a terminal receipt it reads one additional row to confirm source exhaustion. It submits the exact page to `verify_native_snapshot_chunk` on the control connection. The function reads the sealed heap directly, compares every decoded column value, and checks the receipt's ordinal, bounds, count, encoded size, epoch and terminal status. It checks for an extra staged row on the terminal page, checks the cumulative totals, and rejects receipts beyond the terminal ordinal. Verification retains the per-page input limits and adds a source and a staged read pass. The trusted reader owns snapshot import and page acquisition. Qualification beyond the supported heap types must establish comparable PostgreSQL and Iceberg value semantics.

Each successful page advances the durable verification cursor in the same transaction. A replacement verifier reads that cursor and imports the same snapshot before continuing. The reservation fixture exercises exact values at both bigint endpoints, rejected row and receipt mutations, a discarded response, verifier replacement, and invalidation of a partial verification after PostgreSQL restart. [Reservation fixture](../../tests/direct_management/native_snapshot_reservation.py)

## Liveness and cleanup

An unreleased internal keeper holds a foreign key to the launch row. The
controller removes that row before dropping the retained slot. PostgreSQL
refuses removal while a keeper still holds the reservation. Reconciliation
clears the reference only after the original guard and exporter have exited.
It drops all owned heaps and removes their progress and page receipts in
the transaction releasing the reservation. A lock conflict or missing
identity on any table rolls back the entire cleanup.
The [disposable restart fixture](../../tests/direct_management/README.md#managed-snapshot-reservation)
also exercises guard transaction replacement, release rollback and stale
copier epochs. Fresh installations leave the private controller entry points
revoked from ordinary workers. The installed handoff fixture grants only its
registered worker the controller calls needed for its test.

The attempt remains charged when its copier dies. The next authorized attachment replaces the stored epoch and consumes the same committed progress. The keeper is identified by the original backend start and guard virtual transaction. A restart or loss of the keeper or guard invalidates the attempt even if a reader can still inspect a previously imported snapshot. A generation change fences staging under the old attachment. Reconciliation retains the invalidation and release record and preserves the retained slot. Missing or invalidated required history follows explicit rebuild.

## Atomic activation and WAL handoff

The private `activate_native_snapshot` function requires primary READ COMMITTED, synchronous commit, an authenticated current generation, verified coverage and the original live keeper and retained slot. It checks the sealed stage OID and filenode, frozen source layout, empty managed control schema and reserved destination namespace. All destination names must be free. Activation verifies the entire source set before writing any mirror. It creates one local-catalog Iceberg table per verified heap under its final name. It checks the inserted count and compares the exact multiset of rows read back from Iceberg with the heap. The stage has a unique integer primary key. The target must have the same row count as the stage, and its distinct non-null key count must equal its row count. Each target key must find an identical row in the sealed stage, comparing JSONB text under C collation. Together these checks exclude missing keys, duplicate or null target keys and changed values. Two empty tables match. The comparison uses a correlated lookup into the stage and disables presorted aggregates locally so PostgreSQL can sort the distinct keys without sorting full rows. Activation independently checks both private ceilings and runs in one transaction. Key sorting, Iceberg materialization and readback may still use temporary storage. See the [installed measurements](../qualification/m4-development.md#indexed-readback-and-activation-recovery).

The same transaction claims all new Iceberg OIDs, writes one mapping and copy summary per table, and initializes one aggregate snapshot state and stream at the original consistent LSN. A private activation receipt for each source binds the subscription, attempt, generation, source identity, slot, target OID and initial positions for reconciliation after an unknown commit result. The successfully activated keeper rejects later stage work. Its reservation remains charged until the controller closes the original guard and exporter and reconciles, which removes all staging heaps, progress and page receipts and releases the launch pin. Activation receipts and managed mirrors survive cleanup.

After keeper cleanup, the provider that owns the verification function can call
`verify_native_snapshot_activation(subscription, generation, attempt, source_oid)`
under the existing dispatch fence. Both activation and verification take
the first registered source OID and return its mirror OID. Dispatch checks
the complete set of receipts, target identities, mappings and table totals
against the registration and aggregate state. It succeeds only if
the released attempt and all receipts agree with the current primary, launch
configuration, registration and initial control state. It checks the frozen
mapping, copy totals, local Iceberg binding and retained slot. The caller
must keep exclusive control of the slot and hold the final verification
transaction until dispatch resumes. This check cannot repair missing state
or identify a replacement slot solely from a reused name. It rejects an
already active or advanced stream. The retained slot must be valid with restart and confirmed flush positions at or behind the durable replay floor. First feedback follows durable progress. The temporary export slot supplies the original row view. Broader controller recovery, physical object reclamation and release qualification remain open.

### Supervisor admission after private activation

The supervisor calls `prepare_native_worker` on its authenticated connection.
An unresolved keeper returns the expected control schema and two null fields.
The supervisor waits 500 ms, checks the desired service state and retries.
It does not spawn a child in this state. When the original guard and exporter
have exited, preparation reconciles the keeper and commits cleanup before
the next poll. An empty result means the subscription was parked. Unexpected
row counts, cross-subscription schemas, partial nulls and invalid buffer sizes
fail before a child can start.

The first successful admission checks the initial receipt and records
`dispatch_verified_at` on the released keeper in the same transaction.
Subsequent admissions authenticate the current launch generation and check
the original activation, target and copy totals. A stream that has advanced
also requires prior admission, a publication digest, positive publication
counts and a valid slot at or behind the current replay floor. The check
does not authorize feedback. The admission transaction ends before the
supervisor spawns the child. Existing worker generation checks still apply.

### Abandonment before activation

If the original guard or exporter is lost, the attempt cannot resume from
its partial rows. The supervisor waits until both backends exit. It checks
the reservation against the original attempt and generation, derives each
stage name from the attempt and, for multiple tables, the source OID. It
verifies each private heap OID, owner and
enabled guard trigger under an exclusive lock. Contention leaves cleanup
pending for another poll. Missing progress or an inconsistent identity parks
admission with `invalid_control`. No staging rows are used for a fresh copy.

After cleanup commits, normal admission checks the retained slot and
existing activation state again. A new bounded copy is possible only when
the control state is empty and the slot is usable. An activated keeper
without its receipt cannot take this path. See the
[keeper diagnostics](../guides/native-pressure.md#snapshot-keeper-diagnostics).

Run the installed keeper activation fixture against a fresh disposable PostgreSQL database with the current extension SQL, pg_lake's local catalog and writable object storage. Provide a superuser keyword/value connection string with local and loopback trust. Run as the PostgreSQL operating-system user on the database host. The fixture pauses launcher dispatch with a table lock in the empty disposable database and runs the private controller calls through the registered login. It checks rollback, exact committed Iceberg rows, initial managed positions and idempotent stage cleanup after an unknown commit response. [Installed keeper activation fixture](../../tests/direct_management/native_snapshot_installed_activation.py)

```sh
python3 tests/direct_management/native_snapshot_installed_activation.py \
  'host=/var/run/postgresql user=postgres dbname=activation_fixture'
```

Use `--worker` to exercise the installed initializer with the fixture's private selector and grants. The fixture terminates the blocked copier during the second page and checks that the initializer verifies and activates the original rows after replacement. The supervisor reconciles keeper cleanup and dispatches CDC on the retained slot. [Installed handoff probe](../../tests/local_iceberg/managed_snapshot_handoff.py)
