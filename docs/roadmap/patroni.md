# Patroni failover for native Iceberg publication

**Proposed work, unqualified.** This is the agent brief and owning checklist for the Patroni deployment of [native direct publication](native-direct.md). Start with a disposable PostgreSQL 18 cluster. Keep standalone behavior and the packaged journaled default unchanged. Do not enable automatic takeover in a deployed cluster on the strength of this plan.

See the [fixture and continuity design](../design/patroni-preparation.md) for HA1–HA3 implementation inputs.

## Why publish on the leader?

Run the receiver and native publisher on the current Patroni leader, in the same database as the source tables. PostgreSQL owns the Iceberg catalog. A single transaction commits the catalog changes and publication checkpoint together. Physical replication carries that transaction and the application tables to the standbys. Every promotion candidate needs compatible pg_lake and pgduck binaries, configuration, credentials and access to the same durable object storage. Local caches and spill files are disposable.

| Responsibility | Active leader | Standby |
| --- | --- | --- |
| Application changes and publication | Accept writes and decode local WAL | Replay physical WAL and synchronize eligible logical slots |
| Iceberg metadata and maintenance | One fenced owner for publication, compaction, expiration and cleanup | No mutation, export or cleanup against the shared warehouse |
| Supervisor | Admit workers only with verified leadership and ownership | Report readiness and keep publishers stopped |

Standby decoding would still require writes to the leader's catalog and coordination across nodes. Defer it. Analytical reads on standbys are a separate qualification question because a lagging standby or a long query can still reference files the leader wants to delete.

## Safety contract

- Follow the [publication contracts](../design/direct-publication.md). Journaled feedback follows durable journal admission. Direct feedback follows durable publication and cannot pass the **replay floor** while an earlier streamed transaction remains open. A slot behind the checkpoint can require replay. A slot ahead of the safe floor can mean lost history.
- PostgreSQL advisory locks and generation rows serialize cooperating processes on one primary. A partitioned former primary can still believe it owns those rows. Require a demonstrated external fencing mechanism covering old database writes and shared-storage mutations before another node publishes. Patroni callbacks can prompt a check. A callback or a writable local database alone cannot establish ownership.
- Start with strict synchronous replication and promotion restricted to candidates proven to contain the required application and publication commits. Verify effective commit settings, including session overrides. Slot synchronization and synchronous commit serve different purposes. Measure write availability and latency when a required standby falls behind. Document asynchronous promotion separately, including possible loss of acknowledged state and the limits of what the new node can detect locally.
- Never invent a checkpoint, advance a slot past a gap, or accept a new timeline by number alone. If continuity cannot be proved, keep publication and destructive maintenance stopped. Distinguish a temporary readiness failure from lost history requiring operator-directed reconciliation or a fresh snapshot.

## Agent assignments and sequence

The integrator owns the test topology, shared interfaces, migrations and final decision. Assign separate worktrees to A (slots and retention), B (recovery and checkpoints) and C (leadership and storage fencing). Start HA1 together. Run HA2–HA4 in parallel against the agreed contract. Integrate in HA5 before running HA6–HA8. Use disposable nodes, dedicated credentials and an isolated bucket. Preserve failed runs.

- [ ] **HA1 · Reproduce the baseline** (integrator). Pin PostgreSQL 18, Patroni, its distributed configuration store, pg_lake, pgduck, worker and MinIO versions. Provision three database nodes with independent data directories and one shared test warehouse. Record leader identity, timeline, physical slots, subscription generation, logical slot, catalog snapshot and both direct positions. Demonstrate today's behavior on switchover with an isolated workload. Do not weaken the timeline check to make the test pass.
- [ ] **HA2 · Provision and monitor failover slots** (A). Inspect [direct initialization](../../worker/src/direct_init.rs) and managed slot creation. Choose one owner for slot lifecycle for the pinned Patroni version. Preserve the exported snapshot boundary when creating a persistent pgoutput slot with failover enabled. Exclude temporary test slots. Configure logical WAL, sufficient slots and senders, a physical slot per standby, primary connection database, hot standby feedback and standby slot synchronization. Evaluate `synchronized_standby_slots` on each leader against the intended promotion set, including role changes. Measure stalls and retained WAL when a listed physical slot stops advancing. Verify the standby slot is synchronized, persistent, valid and bound to the expected database and plugin before promotion. Recheck usability on the promoted node. Test missing, stale and invalidated slots.
- [ ] **HA3 · Prove continuity** (B). Review [supervisor timeline handling](../../worker/src/supervisor.rs), [direct recovery](../../worker/src/direct_writer.rs), [receiver](../../worker/src/direct.rs), [streaming](../../worker/src/direct_stream.rs) and SQL identity checks. Verify system identifier, database, stream, publication, mapping, target claims and slot. Parse timeline history and require the old timeline to be an ancestor with a fork point covering the required source positions. Separately prove the promoted node retained the publication transaction and the expected ownership state. A source LSN alone cannot prove this. Validate that restart and confirmed flush positions are available and no later than the durable replay floor, which cannot exceed published progress. Test multiple promotions, missing history, a fork before the checkpoint, an unrelated cluster and a rewind.
- [ ] **HA4 · Fence publication and maintenance** (C). Specify the actual Patroni lease, watchdog or infrastructure isolation guarantees and how they prevent stale storage writes and deletes. Inventory extension background workers as well as the replication supervisor. Test loss of leader authority while the former leader still has database clients and storage access. Block new ownership until exclusion is demonstrated. Force a pause during upload, commit and cleanup. Verify old credentials or delayed requests cannot overwrite or remove objects required by the promoted catalog.
- [ ] **HA5 · Integrate takeover** (integrator, A–C). On demotion stop admission, revoke ownership and stop publication and maintenance. After promotion verify leadership and fencing, lock the subscription, recheck HA2 and HA3, then atomically bind the validated timeline and new generation. Reconnect from the durable replay floor and reconcile previously committed effects before feedback. Test a crash at each step, including after rebinding and before the first new publication. Rejoin the old leader only as a follower after rewind or rebuild. Verify readiness again before failback.
- [ ] **HA6 · Run fault trials** (A–C). Execute the matrix below under continuous writes. Record a failed precondition and recovery action for each refused takeover. Include ordinary, grouped and streamed transactions. Run journal regressions independently. Verify the actual primary location of both worker sessions after every transition.
- [ ] **HA7 · Qualify shared-storage safety** (C). Check every current catalog reference after promotion, verify file readability and separate unreferenced uploads from committed files. Exercise compaction and delayed cleanup across failback. Keep standby analytics excluded until read-only execution, snapshot consistency and safe retention through replay lag and long queries have their own passing evidence.
- [ ] **HA8 · Publish a support decision** (integrator). Add an indexed qualification report with exact runtime identities, settings, workload, timelines, fault timestamps, results and raw artifact hashes. Provide an operating guide for readiness, planned switchover, blocked takeover, rebuild, failback and rollback. Report measured recovery time, data loss relative to acknowledged source commits, peak retained WAL and application p99. Identify excluded configurations and link the decision to N14 and the [release gates](release.md).

## Acceptance matrix

Use a client-side ledger outside the cluster to retain transaction IDs and successful commit replies. Track ambiguous replies separately. Include multi-table mutations, deletes and a long streamed transaction overlapping later commits. Compare the ledger, surviving source and mirrors independently. Comparing the mirrors only to the promoted source can hide simultaneous loss.

| Injected event | Required observation |
| --- | --- |
| Planned switchover and failback under load | Exactly one publisher, automatic catch-up on eligible nodes, no manual checkpoint edits |
| Leader loss before commit, after commit before feedback, or during spill | No partial publication or duplicate effects, safe replay floor, exact final row multisets |
| Network partition with old leader retaining storage access | Evidence of fencing before new writes, no conflicting cleanup or catalog references to missing files |
| Missing WAL, invalid slot, unsafe timeline or unproved ownership | No new publication or feedback, explicit blocked reason and tested recovery procedure |
| Slow or unavailable synchronous standby | Measured write and decoding behavior, retained WAL alarms and no silent weakening of the selected policy |
| Asynchronous promotion behind acknowledged commits | Quantified divergence against the external ledger and explicit reconciliation decision |

For a lossless claim, require every acknowledged source commit to survive, no split reads in the qualified reader contract, exact final tables, no feedback beyond durable progress, and repeatable recovery within declared objectives. Report application recovery time separately from mirror catch-up time.

## References for the implementer

- PostgreSQL 18 [logical slot synchronization](https://www.postgresql.org/docs/18/logicaldecoding-explanation.html#LOGICALDECODING-REPLICATION-SLOTS-SYNCHRONIZATION), [replication settings](https://www.postgresql.org/docs/18/runtime-config-replication.html) and [slot status](https://www.postgresql.org/docs/18/view-pg-replication-slots.html).
- Patroni [replication modes](https://patroni.readthedocs.io/en/latest/replication_modes.html), [watchdog](https://patroni.readthedocs.io/en/latest/watchdog.html) and [dynamic configuration](https://patroni.readthedocs.io/en/latest/dynamic_configuration.html). Confirm behavior against the pinned version before selecting settings.
