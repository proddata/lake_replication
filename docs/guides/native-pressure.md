# Managed native admission and WAL pressure

These controls apply to fresh managed native registrations on one PostgreSQL 18 primary and database. Install the matching extension and worker binaries together. There is no in-place migration for earlier experimental native registrations. Journaled subscriptions retain their existing controls.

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
- The supervisor samples the CDC child’s Linux resident memory from procfs after startup and about every ten seconds. Check the sample time, PID and generation. Samples can be stale after a restart or stop. A missing measurement is unknown. Managed streaming is disabled, so there is no managed streamed spill budget. Snapshot work, PostgreSQL memory, temporary files and pgduck have separate resource costs.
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

The native distance starts at the oldest usable restart position among registered slots, including stopped subscriptions. The cluster distance starts at the oldest observed restart position among retaining slots, including physical slots and logical slots in other databases. Each scope counts an overlapping WAL range once. These are LSN distances. Measure free space on the filesystem that holds pg_wal separately. Checkpoints, archiving and PostgreSQL retention settings can also affect space use. An unreserved slot may lose its required WAL at a checkpoint. The minimum safe WAL size summarizes slots with a finite reported value. Check the individual slot to interpret a null value.

The cluster view reports unknown observations explicitly. A missing restart position can also be expected for a newly created physical slot that has never reserved WAL. The state no_retention_observed means no slot had a usable restart position and the view found no unknown or unhealthy slots. Inspect native status and pg_replication_slots to diagnose individual slots.

Set optional cluster-distance alerts independently of the per-subscription alerts. Pass NULL to leave a threshold unset.

~~~sql
SELECT lake_replication.set_native_wal_pressure_limits(268435456, 536870912);
~~~

The view and these thresholds are observational. They leave slot state and WAL feedback untouched.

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

Each reservation uses the current PostgreSQL table sizes, including TOAST. This estimate can include dead tuples and free pages. The copy retains its separate bounds on row count and measured input bytes in the imported snapshot. The reservation identifies the authenticated generation, the copy backend, the original source guard transaction and the temporary logical exporter. If the guard or exporter disappears before verification, the attempt fails and a retry starts a fresh copy with the retained persistent slot. Successful cutover clears the reservation transactionally. Cancellation or process death frees capacity once the copy backend exits. The next admission removes abandoned reservation records, and dropping the subscription removes its reservation record.

## Respond to pressure

- Warning or critical retained WAL calls for checking storage reachability, publication throughput and disk headroom. Restore progress promptly. Alerts do not automatically stop publication. Pausing the worker can increase retention. PostgreSQL can invalidate a slot under a finite retention policy.
- For buffer_limit, the supervisor stops automatic retries. Verify the slot is still healthy. Disable the subscription, review the offending transaction and raise the configured budget if it fits the 8 MiB and 4,096-row maxima. Enable and verify exact catch-up and feedback. Larger transactions require a controlled rebuild or a different supported capture path. Repeated enable without addressing the input can block again.
- For startup_failed, inspect the supervisor log and its credential and connection setup. Correct the dependency, verify the retained slot, then disable and enable. A slot still marked provisioning has an uncertain creation outcome. Inspect the slot binding and logs before taking recovery action. This guard preserves any slot with unverified ownership.
- For retry_exhausted, the native launcher parks the generation after eight child retries. Restore the failed dependency or address snapshot admission, then inspect worker logs and verify slot health. Disable and enable to retry with a fresh worker generation. A healthy retained slot allows replay from the existing boundary. If history was lost, follow the resynchronization procedure.
- Missing or invalidated history requires explicit resynchronization. Record the slot state, generation and publication receipt while the failure is still visible. Keep the old mirror available until a replacement passes validation.

### Rebuild after history loss

1. Confirm the native status reports missing or invalidated history. Save the diagnosis and the existing mirror identities.
2. Disable and drop the old subscription. DROP releases its registration and owned slot but preserves the mirror tables.
3. Register a fresh native subscription with a new subscription name, slot and empty target schema. Apply the intended publication strategy through the normal stopped-state procedure.
4. Wait for consistent bootstrap and verify exact source and mirror rows at a quiescent boundary. Verify new CDC commits and confirmed flush at the new durable replay floor before moving readers. Retain or remove the old tables explicitly after the cutover.

### Managed streaming prerequisites

The installed managed path uses non-streamed capture. The [spill reservation design](../design/native-streaming-spill.md) specifies per-subscription and filesystem limits, measured headroom, crash reconciliation and replay from the durable floor for future managed streaming.
