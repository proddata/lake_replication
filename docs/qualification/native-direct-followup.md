# Native direct follow-up checks

19 December 2026. All changes in this investigation are private fixtures. The [local evidence manifest](../evidence/2026-12-19-native-followup.json) records the checkout, inputs, image identifiers and raw evidence hashes. Local results.json files are under .qualification by project. The original N4 transaction model and the concurrency test ran in a fresh network-isolated PostgreSQL 18.7 container. The native tests used the arm64 [Wave 2 images](native-direct-wave2.md) and pinned storage fixtures.

## Stop, takeover and permissions

The [disposable lifecycle implementation](../../tests/direct_management/README.md) passed 19 checks. One worker held a publication open. The manager's stop request waited on that backend while a different subscription committed. Other readers saw no uncommitted changes. Stop preserved a pinned replay floor. Restart advanced the generation, rejected the old worker and allowed the new generation to advance. A floor-only update produced no new ledger entry. The non-superuser workers could neither transition the service nor write progress directly. The model uses a heap effect ledger. It does not authenticate a real supervisor lease, launch workers, provision credentials, control slots or publish to Iceberg. Keep N9 open pending N8, live integration and upgrade tests.

## Consolidating one 32-transaction batch

The [planner](../../experiments/wal_direct/consolidation/README.md) passed 200 seeded differential cases against checked ordered replay in memory. The native harness then compared two mirrors per arm using the standard private apply_payload function on wave1-durable. The first run compared ordered and folded changes (11 checks). A second run added a separate grouped arm (17 checks). Each started from four seeded rows per table.

| Arm | Input to apply_payload | Final files across both mirrors |
|---|---:|---:|
| Ordered | 384 changes | 130 |
| Folded in survivor order | 198 changes | 130 |
| Folded and grouped by independent destination and operation | 198 changes | 6 |

Both tables ended with 100 rows each and matched ordered replay exactly, including duplicates. Rollback left both initial tables intact. A second application failed the initial-count check. There was no progress row or WAL feedback. The grouped variant changes operation order, so its benefit is specific to the independent keys and fixed schema in this fixture. This does not measure latency or guarantee safe CDC integration. A real writer would also have to authenticate the original receipt before rechecking initial state after an uncertain commit.

## Catalog and maintenance

See the [extended file-count comparison](../performance/wal-direct-late-catalog.md#extending-the-compaction-comparison-to-192-transactions) for the reversed trials. The private experiments leave the packaged journal default unchanged.
