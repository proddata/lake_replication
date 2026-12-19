# Consolidate changes for a current-state mirror

This offline [asynchronous publication experiment](../../../docs/roadmap/async-publication.md) folds repeated writes to a single key across an atomic batch. The offline planner runs independently of SQL and WAL feedback. A separate disposable WAL comparison is described below. The model assumes independent tables with no triggers, inter-key constraints, foreign keys, generated values, history consumers or concurrent writers. It explicitly trusts a frozen mapping for fixture relations 1 and 2 at schema version 1 with columns id bigint PRIMARY KEY and note text. The native implementation would need to verify these conditions before applying anything.

From the repository root run the following example. LSNs are unsigned integers in this fixture. The change objects follow the direct worker's [staging fields](../../../worker/src/staging.rs).

~~~sh
python3 experiments/wal_direct/consolidation/net_changes.py <<'JSON'
{"previous":10,"transactions":[
  {"commit":11,"end":12,"changes":[{"remote_relation_id":1,"relation_schema_version":1,"operation":"insert","new_tuple":{"id":"7","note":"first"}}]},
  {"commit":13,"end":14,"changes":[{"remote_relation_id":1,"relation_schema_version":1,"operation":"update","old_tuple":{"id":"7"},"new_tuple":{"id":"7","note":null}}]}
]}
JSON
python3 -m unittest discover -s tests/performance -p test_consolidation.py
~~~

The result keeps every commit and end position. An insert followed by updates becomes one insert with the last row. Updates collapse into a final update or delete. Insert then delete cancels. Each surviving operation stays at its last contributing position, preserving relative order among survivors. Intermediate transaction states are intentionally unavailable. The first transaction in the example has no remaining changes. **Never commit the output one transaction at a time.**

A writer would have to validate all required initial counts under exclusive target ownership, even for a canceled insert. A missing update target or an already present insert key must fail the batch. Keep the original batch identity, expected prior checkpoint and all source transaction counts, even if the entire batch cancels. The supplied SHA-256 identifies the exact input bytes for diagnostics. The existing direct SQL digest covers submitted changes, so a reduced payload alone cannot establish the original receipt. Native integration requires independent retry and lost-reply tests before acknowledging anything.

Inputs exceeding 32 complete transactions, 4,096 changes or 8 MiB of JSON are rejected before folding. These are input bounds. Python object overhead, output size and PostgreSQL reserialization need separate budgeting. Partial updates including omitted unchanged TOAST fields, key changes or reuse, TRUNCATE, streamed input and schema drift are outside scope. On rejection retain the original ordered input for a separately validated replay.

The [offline tests](../../../tests/performance/test_consolidation.py) compare against key-checked sequential replay across 200 deterministic random windows. The steady-state two-table mixed fixture reduces 384 changes to 198 for a single 32-transaction window. This measures operation counts only. Source ordering, target validation cost, and the remaining shape of adjacent SQL runs determine actual catalog work.

## Native differential fixture

With the private wave1-durable image and pinned storage environment from the [local checks](../../../docs/evidence/2026-12-19-native-wave2.json), run `python3 experiments/wal_direct/consolidation/check.py`. This separate harness maps the trusted synthetic keys to local relation OIDs, checks required initial counts in the applying transaction, and calls the private apply_payload routine on three independent pairs of mirrors. It verifies rollback, exact multiset equality, expected counts and rejection against an already changed target. The fixture assumes exclusive access. Its source positions are synthetic. It never creates a slot, writes progress or sends feedback. Keep it outside both replication workers.

The third arm also groups surviving changes by destination and operation **only for this controlled fixture**. It verifies that each key appears at most once after folding. Independent keys on these two trigger-free tables have no cross-key constraints. This intentionally changes survivor order and would need its own eligibility checks in a real writer. The planner itself preserves survivor order. Never apply the grouped arm to history consumers or a general publication.

## Disposable ordinary WAL overlay

Use the image references from the [WAL comparison manifest](../../../docs/evidence/2026-12-19-native-fold.json) as PUSH_PG_LAKE_IMAGE, PUSH_STORAGE_IMAGE and PUSH_STORAGE_INIT_IMAGE. Verify the image IDs before use. Run from the repository root on an isolated Docker host.

~~~sh
python3 experiments/wal_direct/consolidation/wal_check.py
python3 experiments/wal_direct/consolidation/wal_check.py --paced --modes grouped folded ordered
~~~

Each arm starts fresh with four matching rows per table, creates a slot, then publishes via the unchanged direct binary. Ordered uses the stock experiment SQL. The other arms install [fold.sql](fold.sql) and [publish.sql](publish.sql) only inside their disposable databases. The fixture sets a role default for new connections. Never apply these overrides to an existing deployment.

The worker submits a flat JSONB array. The overlay hashes that original array together with the previous position, last commit and end positions and transaction count. It cannot recover intermediate transaction boundaries from that request. Under the stream row lock, an exact repeat of the latest request returns false before inspecting initial rows. A conflicting request at that position fails. New requests validate the mapping and frozen shapes, then check starting multiplicities including canceled keys. Effects and original progress commit together. Unsupported input fails the ordinary batch. Streamed chunks bypass this experiment.

The native locks protect schema checks. They allow other DML. The isolated fixture provides exclusive writer access by construction. The receipt assumes a trusted worker and intact control tables. It provides no subscription generation fence. The initial-count joins may become expensive as mirrors grow. [Retry assertions](retry.sql) use synthetic positions inside a rollback, followed by a separate real worker exit after commit and before feedback. See the [results and limits](../../../docs/qualification/native-direct-followup.md#ordinary-wal-comparison).

## Aged mirrors, rejected windows and larger groups

Use the pinned storage references above and verify each local image against the [follow-up manifest](../../../docs/evidence/2026-12-19-native-aged.json). These scripts create disposable Docker stacks. Run the commands sequentially from the repository root.

~~~sh
export PUSH_PG_LAKE_IMAGE=lake-local-iceberg:wave1-read_snapshot
WAL_DIRECT_PRELOCK=1 WAL_DIRECT_SELECTIVE_STATS=1 WAL_DIRECT_STATEMENT_SNAPSHOT=1   python3 experiments/wal_direct/consolidation/aged.py grouped ordered ordered grouped
python3 tests/local_iceberg/wal_direct_read_snapshot_journal.py --case lifecycle
PUSH_PG_LAKE_IMAGE=lake-local-iceberg:wave2-guard python3 experiments/wal_direct/consolidation/guard_check.py
PUSH_PG_LAKE_IMAGE=lake-local-iceberg:wave2-batch python3 experiments/wal_direct/consolidation/cap_check.py
~~~

The [aged comparison](aged.py) uses 128 committed seed files of 1,000 negative keys per mirror alongside the four positive starting keys. It checks a 32-commit synthetic fold on each side of seeding before creating the slot. It then offers the same 128 real transactions to each fresh stack. A reader compares row counts, key sums and updated counts across mirrors within each statement. A separate client runs VACUUM on both mirrors in sequence starting five seconds into the trial. Automatic target vacuum is disabled to make the intervention repeatable. The [report](../../../docs/performance/wal-direct-grouped.md) explains the limits of the timing and reader checks.

The [rejection fixture](guard_check.py) is a destructive test inside the disposable stack. It changes a target default, alters a source descriptor and swaps private SQL functions with the worker stopped. The [capacity fixture](cap_check.py) patches only the reviewed grouped SQL transaction ceiling and uses the private [worker overlay](../batch_capacity/README.md). Neither technique is a supported operational recovery procedure.
