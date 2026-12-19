# Managed native admission and WAL pressure

This interface is experimental and applies to fresh native registrations with the opt-in bundle on one PostgreSQL 18 primary and database. Install the matching extension and worker binaries together. There is no in-place migration for earlier experimental native registrations. Journaled subscriptions retain their existing controls.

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

## Respond to pressure

- Warning or critical retained WAL calls for checking storage reachability, publication throughput and disk headroom. Restore progress promptly. Alerts do not automatically stop publication. Pausing the worker can increase retention. PostgreSQL can invalidate a slot under a finite retention policy.
- For buffer_limit, the supervisor stops automatic retries. Verify the slot is still healthy. Disable the subscription, review the offending transaction and raise the configured budget if it fits the 8 MiB and 4,096-row maxima. Enable and verify exact catch-up and feedback. Larger transactions require a controlled rebuild or a different supported capture path. Repeated enable without addressing the input can block again.
- Missing or invalidated history requires explicit resynchronization. Preserve the existing mirror for diagnosis and plan a fresh consistent snapshot. Stop and resume cannot clear a history-loss fence. Never advance feedback manually to relieve pressure.
