# Managed resumable initial copy proposal

The bounded bootstrap in candidate 829bffc admits one copy backend, its independent source DDL guard transaction and its logical exporter before export. It imports the snapshot into one repeatable-read transaction, creates the mirrors and stream receipt, binds the target OIDs, sets the initial replay floor and deletes the reservation in that transaction. The worker keeps the original exporter idle. A retry reconciles durable activation before starting another attempt, and the controller owns the persistent slot throughout. See [the publication contract](direct-publication.md) and the [bounded initializer](../../worker/src/direct_init.rs).

The private [keeper and copier fixtures](../../tests/direct_management/README.md#independent-snapshot-keeper) establish that another backend can import the same live snapshot. The authenticated copier fixture checks that transfer is fenced against chunk writes, including writes by a revoked attachment using the same login. The private Iceberg fixture moves a staged, qualified local-catalog OID into the reserved target namespace in the same transaction as a fixture receipt. The next increment connects these pieces through a common managed attempt and tests explicit boundaries before enabling a new workflow.

## Internal source-to-stage increment

The internal controller fixture exercises installed managed registration, worker fencing and snapshot admission. It stages one registered persistent heap with a single bigint primary key and bigint or text columns. The controller prepares managed control and a reserved empty target namespace, admits the attempt before export, and holds the original DDL guard and temporary exporter. It submits ordered pages from an independent import under the authenticated copier attachment. Staged rows, a page receipt and the next exclusive boundary commit together. Both copy paths share active and aggregate estimated byte limits. A keeper-owned reservation remains charged after copier death and is released with explicit cleanup after the keeper connections close.

The staging heap is private and stores the supported source values as JSONB indexed by their bigint key. The trusted controller supplies the snapshot name returned by the exporter and the source reader supplies the ordered rows and exhaustion status. Stage writes are fenced by the current managed identity, original keeper and retained slot boundary. An independent verification pass, automatic supervisor selection and cleanup, Iceberg activation and WAL handoff are future increments. See the [installed fixture](../../tests/direct_management/README.md#managed-resumable-initial-copy-through-private-stage).

The signed b007c85 ARM64 archive passed five installed staging cases covering
copier replacement before and after page commit, original snapshot contents
after source writes, lost exporter and guard, a guard lost before page commit,
and stale generation. Retained feedback stayed fixed and the private staging
heap and all test slots were removed. The staging-only fixture ran without a
pgduck service and logged query-engine startup errors. Separate tests with
pgduck and object storage passed bounded snapshot admission and the native
lifecycle, including explicit journaled coexistence. [Local evidence](../evidence/2026-12-20-managed-resumable-copy.json)

The controller must keep the staging transaction synchronous and let the
liveness check run at commit. The encoded page budget covers submitted data.
Reading and measuring a large TOAST value may consume additional source
memory. The retained-slot boundary is checked on every page. The attempt's
lifetime limit still requires a keeper that closes the connections and an
operator or supervisor that monitors retained WAL and reconciles cleanup.

## Attempt and attachments

Keep the existing bounded worker and its SQL entry point. Add an internal controller path for one explicit registered source heap with a non-null single bigint primary key and a frozen descriptor. Use the existing subscription, generation, source primary, publication and reserved target identities. The controller opens the source guard and exporter, records their exact backend starts, guard virtual transaction and configured login identities, and admits the attempt before exporting. It records the returned snapshot name and consistent LSN afterward using a READ COMMITTED control transaction. The exporter remains idle. Observation uses another connection, and import is attempted on the actual read connection before any source view is read.

Store the attempt independently from the copier. Start with a single active attachment per attempt identified by generation, monotonic attachment epoch, authenticated login, backend PID and start timestamp. A controller-only compare-and-swap on the previous attachment holds the attempt lock. Copy and activation acquire service, launch and registration fences in their existing order, then the attempt lock, attachment if needed, and table progress. A revoked or forged caller fails before updating attempt state. Capture the committed keyset boundary through a fresh current control connection on attachment change. The actual source reader imports the snapshot on its separate transaction. Imported repeatable-read sessions cannot observe later durable checkpoint metadata.

## Chunk staging and exact coverage

Stage rows into an inaccessible attempt-specific destination with one stable OID and record an ordinal receipt with the lower bound, last key, row/byte counts and terminal status in the same transaction as each staged page. Select by ordered primary key with a strict exclusive lower bound. Keep the initial lower bound null to support the full bigint range. Cap rows and encoded bytes per page, and total attempt bytes, time, tables and retained-WAL headroom independently. Make stage and reconcile use the same identity and boundary checks. After an unknown commit, read the exact receipt and retry only when it is absent and progress still identifies the same authorized boundary. A short or empty terminal receipt has meaning only when its reader reached exhaustion on the original snapshot.

When the complete receipt chain has been staged, fence stage writes and move the attempt to a verifying state. An independent trusted verifier imports the exact same original snapshot, walks ordered source and staged pages in lockstep, and requires exact values and matching exhaustion. A row count alone misses equal-count key substitution and value changes. The page comparison requires two pages of memory and no second full durable heap witness. It introduces a second source and staged read pass. Keep verification resumable only while its attempt, original snapshot and immutable staged revision remain valid. Record per-range verification progress with the row and byte bounds, the staging OID and final receipt boundary. Verify the receipt chain separately so omitted receipts and extra staged rows both fail. A caller-provided snapshot name or a self-reported matching row count alone cannot establish coverage. The trusted reader is responsible for successful import and exact page acquisition, and later qualification must establish comparable PostgreSQL and Iceberg value semantics for every supported type.

The private bounded page fixture compares an independent import of the original snapshot with guarded heap staging. It checks exact decoded bigint and text values, including the bigint endpoints, and detects omission, equal-count key replacement, value replacement and extra rows. [Bounded page fixture](../../tests/direct_management/native_snapshot_page_coverage.py)

## Liveness and cleanup

Count the admitted attempt while the keeper owns the original export, even when a copier dies. A dead copier releases only the current attachment after backend identity is gone, and the next authorized attachment consumes the same committed progress. Identify the keeper by the original backend start and guard virtual transaction. Account for private objects until cleanup is recorded. A restart or loss of the keeper or guard invalidates the attempt even if one copier can still inspect a previously imported snapshot. A generation change stops staging and verification under the old attachment. Keep a retained invalidation and cleanup record, and release capacity only after owned staging is dropped or otherwise reconciled. Attempt cleanup preserves the retained slot. Missing or invalidated required history follows explicit rebuild.

## Atomic activation and WAL handoff

Require a current on-primary transaction with authenticated generation, verified keeper, exact stage OID and frozen source descriptor, complete coverage, target namespace ownership and retained-slot continuity. Bind the stable staged OID into the reserved final target namespace. In that same transaction install the managed mapping and bootstrap state, set both published and replay positions to the original consistent LSN, and write one production activation receipt for the attempt. Consume its reservation after these operations. Retain enough identity to reconcile an unknown activation result on a fresh connection, including generation, source timeline/database, slot, target OIDs, attempt ID and both initial positions. A successful activation and failed cleanup must reconcile to that result without recreating the slots or replaying old pages.

Start CDC only after the durable receipt and exact target and slot ownership agree. Require the controller-owned persistent pgoutput slot to be valid and check that its restart and confirmed flush positions are both at or behind the durable replay floor. First feedback must follow the durable progress state. The temporary export slot supplies the original row view. Maintenance, physical object reclamation, interrupted role changes, restart, lost responses and separate journal regressions still need exact installed qualification before this becomes an operator workflow.
