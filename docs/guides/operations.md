# Operations guide

This guide defines the beta monitoring contract for `lake_replication`.
Run all queries against the pg_lake destination database containing the
`lake_replication` extension.

## Worker login configuration

Launcher-managed subscriptions require a protected credential file with a
non-empty `LAKE_DESTINATION_USER`, including for passwordless authentication.
Select the absolute path globally with `lake_replication.credential_file` or
per subscription with `lake_credential_file`. A missing/blank identity stops
the supervisor before destination connection or child startup. Check its
structured `process_failed` event in the private worker logs, correct the file,
then disable/enable the subscription or reapply its `lake_credential_file`
setting to reload it. The launcher no longer supplies `LAKE_USER=postgres`.

Selecting a login grants no privileges. Use the shipped `WORKER_GRANTS.sql`
and [runtime grant guide](worker-runtime-grants.md) for a fresh non-superuser
login and dedicated schema. Set `lake_journal_worker` to the same login on each
journaled subscription. Follow the [reassignment procedure](worker-runtime-grants.md#reassign-or-revoke-a-journaled-worker)
when changing it. Standalone CLI workers retain their legacy username fallback.

## Subscription status

`lake_replication.subscription_status` is the primary operator interface. It
extends the detailed `service_health` view with derived heartbeat age, durable
journal lag, source-to-Iceberg lag, and a stable health classification.

```sql
SELECT subscription_name,
       health_state,
       health_reason,
       service_state,
       heartbeat_age_seconds,
       source_lag_bytes,
       journal_lag_bytes,
       consecutive_failures,
       receiver_cycles,
       publisher_cycles,
       last_failure_at,
       last_error
FROM lake_replication.subscription_status
ORDER BY subscription_name;
```

Health states have these meanings:

| State | Meaning |
|---|---|
| `healthy` | The subscription is running, its heartbeat is current, and it is not retrying. |
| `degraded` | The service is starting, paused, backing off, or has consecutive failures. |
| `critical` | The subscription/service is in error or its heartbeat is more than 30 seconds old. |
| `stopped` | An operator requested the service to stop. This is not an incident by itself. |

`source_lag_bytes` is the difference between the source's most recently
observed current WAL position and the destination's published checkpoint.
`journal_lag_bytes` is the part already received into the durable destination
journal but not yet published to Iceberg. Source lag is `NULL` until the first
successful source preflight.

The view also retains raw checkpoints and diagnostics. Use those fields when a
summary state needs investigation:

```sql
SELECT subscription_name,
       received_lsn,
       staged_lsn,
       published_lsn,
       acknowledged_lsn,
       observed_current_lsn,
       active_source_address,
       staged_transactions,
       staged_changes,
       last_source_error,
       last_source_candidate_errors,
       last_connection_error
FROM lake_replication.subscription_status
WHERE health_state IN ('degraded', 'critical');
```

## Metrics export

`lake_replication.metrics` exposes one numeric sample per metric and
subscription. `subscription_id` and `subscription_name` are the intended
labels. It can be collected by any PostgreSQL SQL exporter.

```sql
SELECT metric, subscription_id, subscription_name, value
FROM lake_replication.metrics
ORDER BY metric, subscription_id;
```

The interface currently exports:

- `lake_replication_subscription_healthy`;
- `lake_replication_heartbeat_age_seconds`;
- `lake_replication_source_lag_bytes`;
- `lake_replication_journal_lag_bytes`;
- `lake_replication_consecutive_failures`;
- `lake_replication_failures_total`;
- `lake_replication_receiver_cycles_total`;
- `lake_replication_publisher_cycles_total`;
- `lake_replication_staged_transactions`;
- `lake_replication_staged_changes`;
- `lake_replication_reconnections_total`; and
- `lake_replication_source_switches_total`.

Grant a monitoring role only the access it needs:

```sql
GRANT CONNECT ON DATABASE analytics TO replication_monitor;
GRANT USAGE ON SCHEMA lake_replication TO replication_monitor;
GRANT SELECT ON lake_replication.subscription_status,
                lake_replication.metrics
TO replication_monitor;
```

## Engine admission

Beta.3 serializes managed bulk engine transactions across destination databases.
Destination creation, additive schema changes, initial-copy publication and
rebuild promotion share one permit held through commit. Streaming publication
does not request the bulk permit; it has four independent transaction slots.
Initial-copy PostgreSQL staging uses a separate permit.

As `lake_replication_admin` or an authorized database operator, inspect holders
and waiters with:

```sql
SELECT pid, database_name, admission_state, waitstart,
       wait_event_type, wait_event
FROM lake_replication.bulk_admission
ORDER BY waitstart NULLS LAST, pid;
```

An empty view means no managed bulk transaction holds or waits for the permit;
streaming workers can still be active. A queued bulk operation is normal while
another copy or schema transaction commits. Cancellation, transaction rollback
and backend exit release the permit. Temporary schema lock contention propagates
as a retryable SQL error rather than durably pausing the subscription; an
incompatible schema still requires operator attention.

Inspect streaming holders and waiters with:

```sql
SELECT pid, database_name, slot, admission_state, waitstart,
       wait_event_type, wait_event
FROM lake_replication.stream_admission
ORDER BY slot, waitstart NULLS LAST;
```

Four streaming engine transactions may be admitted alongside the bulk transaction.
Nested publication/apply calls reuse their transaction's slot. A request tries any
free slot, then joins one slot's native queue if the pool is full; this does not
promise one global FIFO. Cancellation, rollback and backend exit release slots.
These limits apply within this PostgreSQL instance to managed SQL entry points.

These limits do not bound staging memory, connections, retained source WAL or
application SQL sent directly to the engine. Continue monitoring source WAL and
journal backlog while copies wait.

## Initial-copy pipeline admission (beta.5)

Four instance-wide session leases cover native initial copy through publication,
across all databases. A queued copy opens no source snapshot until admitted.
Inspect the current holders and waiters:

```sql
SELECT * FROM lake_replication.initial_copy_admission;
SHOW lake_replication.initial_copy_pause_ms;
```

Waiters have a NULL slot and use the next available lease. Stop cancels admission;
disconnect releases the lease. The staging connection holds it across commits
and must reacquire after reconnecting. These are admitted-session limits, not
hard CPU, RSS, or remote snapshot-retention limits after a connection failure.

The pause defaults to 40 ms after each committed native staging chunk, holds no
transaction permit, and accepts 0–1,000 ms. Configure it as a superuser and restart
affected subscriptions so new copies capture the setting. Explicit direct-worker
`LAKE_INITIAL_COPY_CHUNK_PAUSE_MS` overrides the PostgreSQL setting. Zero disables
pacing. See [migration and restore contracts](../qualification/checkpoint-chunk-migration-results.md)
for checkpoint/storage changes and post-restore validation.

## Staging and journal admission (beta.4)

Initial-copy append transactions share one instance-wide staging permit. Native
workers acquire it before converting the chunk to JSONB and retain it through
commit. Inspect `lake_replication.staging_admission` for admitted and waiting
backends. Destination worker sessions check disconnected clients every 100 ms;
PostgreSQL cancellation, rollback and backend exit release the permit.

Managed receivers remain connected for up to 64 transactions. Their committed,
unpublished journal defaults to eight transactions and 64 MiB of normalized JSONB
payload per subscription. Inspect and adjust the policy as an administrator:

```sql
SELECT * FROM lake_replication.journal_admission;
UPDATE lake_replication.journal_limits
SET max_transactions = 8, max_payload_bytes = 67108864
WHERE subscription_id = 7;
```

A full journal makes the receiver wait without holding a destination transaction
or acknowledging the waiting commit to the source. Publication frees capacity.
One payload larger than the byte allowance fails explicitly; inspect the error
and raise that subscription's allowance if appropriate before retrying. Lowering
a limit below current usage stops new admission until the backlog drains.

These budgets measure committed unpublished logical payload, excluding physical
storage overhead, decode buffers and incomplete streamed transactions. They are
not a total memory bound. Keep monitoring source WAL retention during backpressure.

DISABLE cancels only the subscription's named destination worker queries before
waiting for their transaction fences to drain. It fails after five seconds if
those fences cannot drain. Re-enabling advances the generation so obsolete
workers cannot resume mutations. Receiver cycle counters advance when a receiver
starts; publisher counters report completed invocations on supervisor heartbeats,
including while a receiver stays connected.

## Journal and staging retention

Run the bundle's read-only report with `psql` against the destination as a DBA
with existing access to the journal and staging tables. The
`lake_replication_admin` role alone lacks that access. Run from the extracted
bundle and omit `-v subscription_id=7` to inspect all journaled subscriptions,
including stopped ones:

```sh
psql -X -x --dbname analytics -v subscription_id=7 --file JOURNAL_RETENTION.sql
```

The report counts retained live rows and returns the oldest age in each category
at one SQL snapshot. A blank age means the corresponding timestamp is absent.
Initial-copy row counts include both legacy rows and rows packed in chunks.
These queries scan stored records without returning application payloads. Use
the subscription filter when investigating a large backlog.

| Destination copy | Retention and recovery |
| --- | --- |
| Published journal transactions, changes and batches | Maintenance runs on service cycles, with a default five-minute interval after a successful run, and defaults to deleting at most 1,000 transactions and 1,000 batches per run. Transactions must have been published at or before the retention cutoff, which defaults to one day ago. Their end LSN must be at or below both the published and acknowledged checkpoints. Changes cascade with transaction deletion. A batch also needs to have no remaining transaction references. The report's eligible transaction count applies the current policy and checkpoint boundary before scheduling and per-run limits. |
| Staged or publishing journal transactions | Maintenance keeps pending transactions regardless of age, including data already acknowledged to the source. Use the journal lag and oldest unpublished age to investigate a stalled publisher. Preserve these rows for replay. |
| Incomplete initial copies | Staged rows can remain after a stop or failure. A managed retry acquires the subscription's initial-sync lock and checks that all four checkpoints are still zero and the subscription has not begun streaming before discarding the incomplete copy and acquiring a fresh snapshot. Age alone cannot determine whether a copy is active or safe to discard. |
| Completed initial copies | The copy rows can remain in the backing stores after cutover. Published-journal maintenance does not clean these stores. Dropping the subscription through the managed lifecycle removes its initial-copy state and staging rows. |
| Incomplete streamed transactions | Segments can remain after an interruption, and journal maintenance has no age-based sweep for them. Successful admission of the completed transaction and stream abort remove that stream. A replayed first segment replaces the existing stream for the same XID. |

Stopping a subscription preserves its state for recovery. A successful managed
drop removes the live journal, initial-copy and streamed records for that
subscription. The Iceberg mirror and its storage lifecycle remain under the
operator's control. A DBA can change the published-journal policy with
`lake_replication.configure_journal_maintenance(subscription_id, enabled,
retention_interval, cleanup_interval, max_transactions_per_run)`.

The report counts live destination PostgreSQL rows. Deleted data can persist in
MVCC storage, PostgreSQL WAL and WAL archives, and in physical backups taken
before deletion. Logical dumps of extension configuration can include journal
payloads and both initial-copy stores, plus streamed rows from incomplete
transactions. Treat those dumps, backups and archives as application data.
Worker logs can include error details. Set access and expiry policies for these
copies and logs, accounting for restore objectives and replay requirements.
Inspect retained state after restore and verify source slot continuity before
re-enabling replication. See the
[backup and restore procedure](upgrade-and-rollback.md).

## Suggested alerts

Tune lag thresholds to the workload and service-level objective. These are
safe starting points for the beta:

| Alert | Condition | Initial severity |
|---|---|---|
| Service critical | `health_state = 'critical'` for 1 minute | Page |
| Repeated retry | `consecutive_failures >= 3` for 5 minutes | Page |
| Stale heartbeat | `heartbeat_age_seconds > 30` while desired state is `running` | Page |
| Source lag | `source_lag_bytes > 1 GiB` for 10 minutes | Ticket/page according to WAL budget |
| Journal backlog | `journal_lag_bytes > 256 MiB` for 10 minutes | Ticket |
| No receiver progress | staged checkpoint stays unchanged for 10 minutes while running with growing source lag | Ticket |
| Source switch | increase in `lake_replication_source_switches_total` | Informational; correlate with HA events |

A direct SQL alert query is useful before a metrics exporter is installed:

```sql
SELECT subscription_name, health_state, health_reason,
       heartbeat_age_seconds, source_lag_bytes, journal_lag_bytes,
       consecutive_failures, last_error
FROM lake_replication.subscription_status
WHERE health_state = 'critical'
   OR consecutive_failures >= 3
   OR source_lag_bytes > 1073741824
   OR journal_lag_bytes > 268435456;
```

## Structured worker logs

Every Rust worker writes one JSON object per line. Informational events go to
stdout; warnings and errors go to stderr. The subscription launcher redirects
both streams to its configured `lake_replication.log_directory`.

The default (an empty setting) creates `lake_replication_logs` under PostgreSQL's
data directory with mode `0700`. An explicit path must be absolute and already
exist. The directory must belong to the PostgreSQL OS user and grant no group
or other permissions. Logs are created with mode `0600`. Symlink directories,
symlink logs, hardlinked logs, nonregular files, and logs owned by another user
or granting group/other access are rejected. An unsafe log path prevents the
worker from starting and produces a warning in the PostgreSQL server log.

When upgrading an installation with an explicit log directory, stop the
subscriptions and ensure the directory has mode `0700` and its existing regular
log files have mode `0600`, all owned by the PostgreSQL OS user, before restarting.
The launcher refuses unsafe existing files rather than changing their permissions.

Each record has stable common fields:

```json
{
  "timestamp_unix_ms": 1789963200000,
  "level": "WARN",
  "component": "supervisor",
  "event": "cycle_failed",
  "pid": 4242,
  "message": "worker cycle failed; retrying in 1000ms: ...",
  "subscription_id": "7",
  "retry_in_ms": "1000",
  "consecutive_failures": "1",
  "error": "..."
}
```

Event-specific values are strings. Important event names include
`replication_started`, `transaction_staged`, `snapshot_acquired`,
`initial_copy_completed`, `batch_published`, `cycle_failed`,
`destination_connection_lost`, `destination_connection_restored`, and
`process_failed`.

Configure log rotation for the worker directory with the host's standard log
manager. Do not grant untrusted users write access: the PostgreSQL operating
system user must own the directory, and log records can contain relation names,
LSNs, and database error details.

## First-response checklist

1. Query `subscription_status` and record the health reason, lag, checkpoints,
   active source, and last error.
2. Inspect recent `supervisor` events for retry, source-continuity, or
   destination-connection failures.
3. If source lag grows but journal lag is near zero, investigate source access,
   the logical slot, TLS/authentication, and WAL retention.
4. If journal lag grows, investigate the publisher, pg_lake, object storage,
   destination locks, and destination disk space.
5. Do not drop or recreate a slot to clear an alert. A missing, invalidated, or
   unexpectedly advanced slot is a fail-closed condition requiring a controlled
   rebuild.
6. Use `ALTER SUBSCRIPTION name DISABLE` to stop work deliberately. Preserve
   the status rows and logs until the incident has been understood.

## Known beta boundaries

- Metrics are pulled through SQL; this project does not run an HTTP metrics
  listener.
- Lag is measured in WAL bytes, not wall-clock seconds.
- The 30-second heartbeat classification is fixed in the initial extension
  version. Exporters may apply a stricter threshold.
- [Upgrade, backup, and rollback procedures](upgrade-and-rollback.md) are
  documented separately; uninstall instructions ship inside each bundle.
