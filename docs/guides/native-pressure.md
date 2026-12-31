# Managed native admission and pressure

These controls apply to fresh managed native registrations on one PostgreSQL 18 primary and database. Install the matching extension and worker binaries together. There is no in-place migration for earlier experimental native registrations. Journaled subscriptions retain their existing controls.

## Stock reader retention

Run `python3 check-native.py --max-reader-seconds 90` for a 60-second transaction
limit plus a 30-second margin. Include idle time and the longest permitted reader
when setting the budget. Combine this option with `--expect` and `--check-schema`.
The JSON field `reader_retention` reports the budget, observed orphan retention
in seconds and status. Retention at or below the budget is critical (exit 2).
Unavailable or invalid observations are unknown (exit 3) unless a more severe
issue takes precedence. Check the monitor login's access to pg_lake if the
probe fails. This measures the monitoring session only. Verify maintenance
worker settings, reader timeouts and object storage lifecycle rules separately.
The bundle also includes `PG_LAKE_PREREQUISITE/check-reader-retention.sql`
for a manual check.

### Long-running reader transactions

Run `python3 check-native.py --max-reader-seconds 90 --reader-login stock_reader`
for a dedicated database login. The `reader_activity` field includes the open
transaction count and the oldest age in seconds, including idle transactions.
An age at or above the budget is critical. Before cleanup, investigate the
reader and confirm old files will remain available until the transaction ends.

Missing logins and sessions with hidden or disabled activity tracking produce
unknown status. Use a monitoring account already authorized to see the reader's
statistics. Do not grant broad statistics access to ordinary readers. Run once
per actual backend login and database. This samples client sessions only.
It cannot identify individual pool clients sharing a login, enforce timeouts,
or guarantee that cleanup is safe between samples.

## Automated pressure check

Run `python3 check-native.py --expect orders_to_iceberg --wal-response-bytes 134217728`
from the unpacked bundle. Set the usual libpq environment for the destination
database and a trusted administrator login. The program uses `psql` in one
read-only transaction. Use a passfile for authentication. It never prompts.
Repeat `--expect` for each subscription that must be enabled. Schedule this
command in the existing monitoring service and retain the JSON output.

| Exit | Meaning |
| --- | --- |
| 0 | Observed subscriptions are active, positions are present and pressure is normal |
| 1 | Warning, including stopped subscriptions, unavailable senders or disabled free-space floors |
| 2 | Critical pressure, exhausted allowance, or a required subscription is missing or disabled |
| 3 | Unknown, including missing observations, standby, connection failure or timeout |

The JSON field `native_wal` measures retention for registrations in the
connected database. It counts overlapping WAL ranges once from the oldest
usable restart LSN to the sampled WAL position. Check `limiting_slots` for
all slots at that position. If `complete` is false, inspect `unobserved_slots`
and registration coverage. The reported bytes then cover only usable
observations. Check the cluster and filesystem observations separately.

When the provider allows unlimited slot retention, set alerts on the
observed native WAL range as well as checking free space. For example,
add `--native-wal-warning-bytes 268435456 --native-wal-critical-bytes 536870912`
to warn at 256 MiB and report critical at 512 MiB. Either option can be used
alone. Choose positive thresholds that leave time to respond at the peak
WAL rate. If both are set, warning must be lower. Incomplete coverage
reports unknown unless a critical condition already applies, including a
measured lower bound at the critical threshold. These alerts do not limit
WAL growth or advance slots.

Add `--check-schema` for a periodic catalog check against the frozen mappings.
This scans every registered mapping, so it can run less frequently than the
pressure check. Even an apparent nullable append reports critical drift
because the current managed path requires frozen schemas. An inactive mapping
before bootstrap reports unknown.

Critical findings take priority over unknowns, followed by warnings. Inspect
`issues` for all findings. A failure to collect the sample produces a short
error in place of the database report. Override the ten-second client timeout
with `--timeout` in seconds. The command omits raw worker and connection errors.

The example budgets 128 MiB for additional WAL during incident response.
Choose a value from peak measured WAL generation per second multiplied by
the time to detect and intervene, allowing for bursts. The monitor compares
the budget independently against the smallest finite slot allowance and
available space above the WAL floor after snapshot reservations. When both
paths share storage it also checks the data floor. It never adds overlapping
allowances. A null slot allowance provides no finite estimate. Healthy samples
cannot prove reader freshness or predict future throughput. The monitor
does not change reservations, retry workers, drop slots or acknowledge WAL.

## Slot retention and provider responsibilities

The read-only `MANAGED_ADMIN_CHECK.sql` emits a non-blocking
`slot_wal_retention` warning when `max_slot_wal_keep_size = -1`. PostgreSQL
then places no size limit on WAL retained by replication slots. A stalled
native mirror can pin WAL during an object storage outage. Disabling a
subscription leaves its slot in place and WAL can continue to grow.

The extension reports retention, limiting slots and pressure. It leaves
cluster settings and slot positions unchanged during monitoring. The
provider manages storage and PostgreSQL retention policy. Operators should
confirm disk alerts, escalation and the time available to restore publication
or increase capacity. Verify these protections on the target service before
production use. A finite setting takes effect at checkpoints and can
invalidate a lagging slot. Allow for WAL from other activity and checkpoint
timing. If history is lost, follow the explicit rebuild procedure below.
Never advance a slot past unpublished data to free disk space.

## Inspect pressure

As the extension owner or a member of the trusted lake_replication_admin role, run the following query on the primary.

~~~sql
SELECT subscription_name, publication_strategy, service_state, slot_health,
       pressure_state, recovery_action, retained_wal_bytes, safe_wal_size,
       publication_distance_bytes, published_lsn, replay_floor, confirmed_flush_lsn,
       commits, publications, mean_commits_per_publication,
       native_sample_rss_bytes, native_sample_at, total_failures, next_retry_at
FROM lake_replication.native_subscription_status;
~~~

- The publication distance measures cluster WAL generated since publication. Unrelated writes contribute to it. It cannot tell you how many subscribed transactions are waiting. Retention uses the slot restart LSN. Several slots can retain the same segments, so adding their distances overstates disk use. Check free disk and PostgreSQL slot retention settings independently. A null safe_wal_size can mean unlimited retention or a lost slot.
- The supervisor samples the CDC child’s Linux resident memory from procfs after startup and about every ten seconds. Check the sample time, PID and generation. Samples can be stale after a restart or stop. A missing measurement is unknown. Snapshot work, PostgreSQL memory, temporary files and pgduck have separate resource costs.
- Counters reflect the scoped publication receipt. The mean includes earlier publications in that registration. Service failures count supervisor reports. Internal worker retries can occur without a service failure. A stopped subscription can still retain WAL and reach critical pressure.

### Cluster slot retention

The trusted administrator can inspect native registrations and cluster-wide slot retention together.

~~~sql
SELECT oldest_native_slot, native_retained_wal_bytes, stopped_native_slots,
       oldest_cluster_slot, oldest_cluster_slot_type, cluster_retained_wal_bytes,
       min_native_safe_wal_size, min_cluster_safe_wal_size, unknown_cluster_slots,
       missing_native_slots, invalidated_native_slots, unreserved_cluster_slots,
       pressure_state, recovery_action
FROM lake_replication.native_wal_pressure;
~~~

The native distance starts at the oldest usable restart position among registered slots, including stopped subscriptions. The cluster distance starts at the oldest observed restart position among retaining slots, including physical slots and logical slots in other databases. Each scope counts an overlapping WAL range once. These are LSN distances. Inspect actual space in the filesystem pressure view below. Checkpoints, archiving and PostgreSQL retention settings can also affect space use. An unreserved slot may lose its required WAL at a checkpoint. The minimum safe WAL size summarizes slots with a finite reported value. Check the individual slot to interpret a null value.

The cluster view reports unknown observations explicitly. A missing restart position can also be expected for a newly created physical slot that has never reserved WAL. The state no_retention_observed means no slot had a usable restart position and the view found no unknown or unhealthy slots. Inspect native status and pg_replication_slots to diagnose individual slots.

Set optional cluster-distance alerts independently of the per-subscription alerts. Pass NULL to leave a threshold unset.

~~~sql
SELECT lake_replication.set_native_wal_pressure_limits(268435456, 536870912);
~~~

The view and these thresholds are observational. They leave slot state and WAL feedback untouched.

### Filesystem headroom

The trusted administrator can measure physical space while subscriptions are running or stopped. Each query samples the data directory and `pg_wal` from the PostgreSQL server. The WAL sample follows a symlink to a separate mount. `available_bytes` counts blocks available to the PostgreSQL operating-system user. `shared_filesystem` reports whether both directories have the same filesystem device ID.

~~~sql
SELECT filesystem, sampled_at, shared_filesystem, available_bytes,
       min_free_bytes, estimated_snapshot_bytes, pressure_state
FROM lake_replication.native_filesystem_pressure;
~~~

Configure optional free-space floors before admitting new snapshots. This example reserves 2 GiB of data filesystem headroom and 4 GiB of WAL filesystem headroom. Run the setter at READ COMMITTED isolation and pass NULL to disable either floor. Each floor defaults to NULL.

~~~sql
SELECT lake_replication.set_native_filesystem_limits(2147483648, 4294967296);
~~~

The data floor includes the full estimated size of every active snapshot and the incoming snapshot. When data and WAL share a filesystem, both floors compare that same estimate with available space. A separate WAL filesystem uses its configured floor directly. This conservative estimate can include space already used by copies in progress. A configured floor refuses a new snapshot with SQLSTATE `53000` when projected headroom is below the floor or the required measurement is unknown. The view reports `critical` or `unknown` for those conditions based on current active work. `unconfigured` means the measurement succeeded and that floor is disabled.

The private resumable keeper also checks configured floors at copy and
verification boundaries and before and after the activation write. The
current attempt is already included in active estimates. Cleanup can proceed
under pressure. Ordinary bounded bootstrap checks these floors at admission.

For private keeper tests an administrator can also set a database-wide
limit applied independently to each keeper's persistent slot.

~~~sql
SELECT lake_replication.set_native_keeper_wal_limit(536870912);
~~~

The default is NULL. Pass NULL to disable the limit. At admission and each
keeper check the worker compares the current WAL insert position with that
slot's restart position. The distance includes WAL generated by other work
in the cluster. An unknown distance or an overrun refuses the operation
with SQLSTATE `53000`. This leaves the cluster alert thresholds unchanged.
Checks happen between operations and cannot bound writes inside a running
statement. The slot continues to retain WAL after refusal. Check its health,
provision capacity and reassess the limit before retrying. If required WAL
is gone, follow the resynchronization procedure.

Choose floors with room for concurrent application writes, PostgreSQL bookkeeping and retained WAL. The check admits estimated work and other processes can allocate immediately afterward. Monitor filesystem quotas, free inodes, separate tablespaces, temporary storage and pgduck storage independently. CDC can continue publishing while a pending snapshot is refused.

## Configure admission

The following examples use a two-subscription ceiling and 16 MiB of aggregate CDC buffer reservations. Choose values for the actual host. Run configuration operations separately from long transactions.

~~~sql
SELECT lake_replication.set_native_resource_limits(2, 16777216);
ALTER SUBSCRIPTION managed_native DISABLE;
SELECT lake_replication.set_native_subscription_budget(
    subscription_id, 4194304, 268435456, 536870912)
FROM lake_replication.native_subscription_status
WHERE subscription_name='managed_native';
ALTER SUBSCRIPTION managed_native ENABLE;
~~~

Fresh CREATE reserves 8 MiB. The example lowers one subscription to 4 MiB and sets WAL warning and critical distances of 256 and 512 MiB. Positive thresholds are independent and warning must be lower than critical when both are set. Pass NULL to disable a threshold or aggregate cap. Both aggregate ceilings default to unlimited. Zero blocks new reservations for that resource. Existing reservations prevent lowering a ceiling below current use. An enabled subscription may change thresholds with its existing buffer size. Buffer changes require DISABLE. Setters require administrator access. Lifecycle commands retain their own authorization requirements.

CREATE and ENABLE reserve capacity transactionally. A refusal with SQLSTATE 53000 leaves the existing generation and slot untouched. Review reserved_subscriptions and reserved_cdc_buffer_bytes before increasing limits. DISABLE and DROP release the reservation. A failed but still enabled subscription keeps its reservation until explicitly stopped or dropped. Reservations account for logical CDC buffer charges, including row and encoded batch checks. They do not bound process RSS, snapshot copy, concurrent shutdown, or physical WAL growth.

### Admit snapshots

Configure active copy count, estimated bytes per copy, and estimated bytes across active copies independently. Run the setter at READ COMMITTED isolation. Each limit defaults to NULL. Lowering a limit below an active reservation fails with SQLSTATE 53000.

~~~sql
SELECT lake_replication.set_native_snapshot_limits(1, 67108864, 67108864);
SELECT subscription_id, generation, backend_pid, estimated_copy_bytes
FROM lake_replication.native_snapshot_status;
~~~

Each reservation uses the current PostgreSQL table sizes, including TOAST. This estimate can include dead tuples and free pages. The copy retains its separate bounds on row count and measured input bytes in the imported snapshot. The reservation identifies the authenticated generation, the copy backend, the original source guard transaction and the temporary logical exporter. If the guard or exporter disappears before verification, the attempt fails and a retry starts a fresh copy with the retained persistent slot. Successful cutover clears the reservation transactionally. For bounded bootstrap, cancellation or process death frees capacity once the copy backend exits. The next admission removes abandoned reservation records, and dropping the subscription removes its reservation record.

### Limit resumable staging across subscriptions

An administrator can cap the total encoded bytes in resumable stages within
one database. For example, the following allows 256 MiB.

~~~sql
SELECT lake_replication.set_native_staging_limit(268435456);
SELECT staged_bytes, max_staged_bytes FROM lake_replication.native_staging_budget;
~~~

The default is NULL (unlimited). Zero refuses new pages. Each page charges
the byte length of its JSONB text, including the empty terminal array.
The charge and stage writes commit together. A page that would exceed the
cap fails with SQLSTATE 53000 and leaves its receipt and progress unchanged.
The same error prevents lowering the cap below current usage.

Charges survive copier replacement and remain until cleanup of the private
stage commits. If a copy stalls, check pending keeper cleanup and the space
needed to finish the copy. A cap shared by several partial copies can leave
too little room for any to finish. Reduce copy concurrency or increase the
cap after checking disk headroom. Keep monitoring retained WAL. This limit
excludes bounded bootstrap, journaled staging, process memory and physical
storage overhead.

### Snapshot keeper diagnostics

The development keeper path holds its reservation independently of the
copier. The packaged monitor and `native_subscription_status` report
`snapshot_keeper_state`, `snapshot_keeper_age_seconds` and
`snapshot_cleanup_waiting`. A null state means no pending keeper work was
observed. Age counts from admission until cleanup. During `dispatch_pending`
it measures the time since cleanup instead.

| State | What to check |
| --- | --- |
| `admitted` | The keeper is preparing the export. Check source and slot availability. |
| `copying` | The original snapshot remains in use during staging and verification. Monitor retained WAL and space. |
| `cleanup_waiting` | Check the original guard and exporter connections and any conflicting staging locks. The supervisor retries contention. |
| `dispatch_pending` | Cleanup completed after activation. Check the service and receipt verification before expecting CDC. |

Any pending state adds a warning. Critical or unknown observations can
still determine the overall result. Preserve the retained slot and private
control state if the service reports `invalid_control`. A missing progress
record or a mismatched staging table requires investigation before retry.
Fresh subscriptions still use bounded bootstrap.

## Respond to pressure

- Warning or critical retained WAL calls for checking storage reachability, publication throughput and disk headroom. Restore progress promptly. Alerts do not automatically stop publication. Pausing the worker can increase retention. PostgreSQL can invalidate a slot under a finite retention policy.
- For a snapshot headroom refusal, check the measured space against the configured floor and active estimates. Free space or increase filesystem capacity, then verify bootstrap. A request can be refused while the view reports `normal` because the new reservation would push usage below the floor. The provisioned slot can retain WAL while the snapshot waits. If the generation reaches `retry_exhausted`, disable and enable it after verifying the slot.
- For buffer_limit, the supervisor stops automatic retries. Verify the slot is still healthy. Disable the subscription, review the offending transaction and raise the configured budget if it fits the 8 MiB and 4,096-row maxima. Enable and verify exact catch-up and feedback. Larger transactions require a controlled rebuild or a different supported capture path. Repeated enable without addressing the input can block again.
- For startup_failed, inspect the supervisor log and its credential and connection setup. Correct the dependency, verify the retained slot, then disable and enable. A slot still marked provisioning has an uncertain creation outcome. Inspect the slot binding and logs before taking recovery action. This guard preserves any slot with unverified ownership.
- For retry_exhausted, the native launcher parks the generation after eight child retries. Restore the failed dependency or address snapshot admission, then inspect worker logs and verify slot health. Disable and enable to retry with a fresh worker generation. A healthy retained slot allows replay from the existing boundary. If history was lost, follow the resynchronization procedure.
- Missing or invalidated history requires explicit resynchronization. Record the slot state, generation and publication receipt while the failure is still visible. Keep the old mirror available until a replacement passes validation.

### Rebuild after history loss

1. Confirm the native status reports missing or invalidated history. Save the diagnosis and the existing mirror identities.
2. Disable and drop the old subscription. DROP releases its registration and owned slot but preserves the mirror tables.
3. Register a fresh native subscription with a new subscription name, slot and empty target schema. Apply the intended publication strategy through the normal stopped-state procedure.
4. Wait for consistent bootstrap and verify exact source and mirror rows at a quiescent boundary. Verify new CDC commits and confirmed flush at the new durable replay floor before moving readers. Retain or remove the old tables explicitly after the cutover.

### Configure managed streaming

Fresh standalone subscriptions use non-streamed capture. The development
bundle offers opt-in streaming for an initialized, ordered native mirror
on its original primary. This option still needs production qualification.
Use the subscription owner to stop and resume it. The configuration call
requires the extension owner or `lake_replication_admin`.

~~~sql
ALTER SUBSCRIPTION managed_native DISABLE;
SELECT subscription_id, service_state, slot_active, slot_health,
       published_lsn, replay_floor, streaming_enabled
FROM lake_replication.native_subscription_status
WHERE subscription_name='managed_native';
~~~

Wait for `stopped`, an inactive healthy slot and equal replay and publication
positions. If replay trails, resume in the existing mode and let the open
transaction finish before stopping again. Check available space for application
writes, WAL and spill on the data filesystem. Choose an appropriate free-space
floor before enabling. This example uses a 1 GiB floor.

~~~sql
SELECT lake_replication.configure_native_streaming(
    subscription_id, true,
    '{"min_free_bytes":1073741824,"filesystem_bytes":1073741824}'::jsonb)
FROM lake_replication.native_subscription_status
WHERE subscription_name='managed_native';
ALTER SUBSCRIPTION managed_native ENABLE;
~~~

Check `streaming_enabled`, active slot and fresh samples after resume.
To return to ordinary capture, repeat the stop and receipt checks, call
`lake_replication.configure_native_streaming(subscription_id, false)`
with the numeric ID and re-enable the subscription. Disabling the subscription
alone preserves its mode. Changing mode does not move a receipt or advance WAL.

Options are positive integer byte counts. Omitted values use defaults on
each call. The subscription quota defaults to 256 MiB (maximum 1 GiB),
the shared filesystem quota to 1 GiB and the free-space floor to 64 MiB
(each at most 1 TiB). Use the same three settings for all streams sharing
the PostgreSQL data directory, including across databases. The ledger refuses
a conflicting policy while any owners or claims remain. A transaction that
cannot fit stops capture and the slot can continue retaining WAL.

PostgreSQL creates private `data` and `registry` directories under
`$PGDATA/lake_replication_spill`. It records their device and inode identities
in `$PGDATA/lake_replication_spill.identity`. The API accepts no paths.
Provisioning requires PostgreSQL-owned PGDATA with mode 0700 or 0750 and
a path free of symlinks. SQL rollback undoes grants and configuration.
Created directories can persist and are verified on reuse. Keep the marker
and directories together. After a partial provisioning failure, directory
replacement or restore to a new filesystem, stop affected workers and verify
the original identities and retained WAL before recovery. Never delete a live
ledger or edit identities to bypass a failed check. Spill contents are
disposable but may contain application data and be included in physical backups.

### Development spill diagnostics

For streamed subscriptions, `check-native.py` includes the latest spill observation
from `native_subscription_status` when `streaming_enabled` is true. A stale
or unavailable sample is unknown. Inspect `spill_sample_at` and
`spill_sample_state` alongside service state and slot health.

~~~sql
SELECT subscription_name, streaming_enabled, spill_sample_state, spill_sample_at,
       spill_device, spill_reservations, spill_extent_bytes, spill_charged_bytes, spill_abandoned_bytes,
       spill_subscription_limit_bytes, spill_filesystem_charged_bytes,
       spill_filesystem_abandoned_bytes, spill_filesystem_limit_bytes,
       spill_available_bytes, spill_min_free_bytes, spill_available_inodes
FROM lake_replication.native_subscription_status;
~~~

The configuration uses `extent_bytes` as the maximum
spill payload for one transaction. It defaults to 16 MiB and must fit the
subscription byte limit. `step_bytes` is the payload capacity reserved on
the first spill write and the increment used to grow that reservation,
bounded by the transaction maximum. It must be positive and at most
`extent_bytes`, and defaults to the smaller of 1 MiB and `extent_bytes`.
The maximum may exceed the shared filesystem quota if one step fits both
quotas after filesystem rounding and metadata. Growth is subject to the
remaining quotas and free-space floors at the time of each admission.

`spill_extent_bytes` reports the charge for a new transaction's initial
step, including filesystem rounding and metadata. The monitor warns when
either quota cannot fit that charge or reaches 90% charged. It also warns
when free bytes fall to 110% of the measured filesystem floor or below,
free inodes reach zero, or abandoned claims still carry a charge.
Filesystem totals include all reservations charged by the coordinator.
Subscriptions on the same spill device may report the same filesystem
totals. Check the retained slot, durable replay floor and generation before
investigating abandoned claims. The coordinator evaluates admission with its
own current measurement and reservation accounting. [Spill reservation design](../design/native-streaming-spill.md)
