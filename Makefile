COMPOSE = docker compose -p lake-replication-lab -f deploy/docker-compose/compose.yml
FAILOVER_COMPOSE = docker compose -p lake-replication-failover-lab -f deploy/failover/compose.yml
PATRONI_COMPOSE = docker compose -p lake-replication-patroni-lab -f deploy/patroni/compose.yml
SLOT_LOSS_COMPOSE = docker compose -p lake-replication-slot-loss-lab -f deploy/slot-loss/compose.yml
SCRAM_COMPOSE = docker compose -p lake-replication-scram-lab -f deploy/scram/compose.yml
TLS_COMPOSE = docker compose -p lake-replication-tls-lab -f deploy/tls/compose.yml
POC_COMPOSE = docker compose -p lake-replication-poc -f deploy/poc/compose.yml
QUALIFICATION_COMPOSE = docker compose -f deploy/qualification/compose.yml
PG_LAKE_REV ?= $(shell git -C vendor/pg_lake rev-parse HEAD)
.DEFAULT_GOAL := lab-build

.PHONY: upstream-source

.PHONY: lab-build lab-up lab-test lab-crash-test lab-logs lab-stop performance-test failover-up failover-test failover-stop patroni-up patroni-test patroni-stop slot-loss-up slot-loss-test slot-loss-stop scram-test tls-test journal-install journal-test journal-maintenance-test transport-test publisher-test mutations-test streaming-test empty-filtered-test receiver-progress-test admission-test lifecycle-test lifecycle-upgrade-test lifecycle-fault-test toast-test initial-sync-test multi-table-test auto-schema-test schema-evolution-test rebuild-test supervisor-test source-continuity-test source-endpoints-test iceberg-maintenance-test native-subscription-spike-test postgres-integration-test lake-replication-extension lake-replication-extension-test install-bundle install-bundles install-bundle-test qualification-test compatibility-test poc-build poc-up poc-ui poc-logs poc-stop poc-down check
upstream-source:
	python3 deploy/prepare-upstream.py $(PG_LAKE_REV)

lab-build: upstream-source
	PG_LAKE_REV=$(PG_LAKE_REV) $(COMPOSE) build
lab-up: upstream-source
	PG_LAKE_REV=$(PG_LAKE_REV) $(COMPOSE) up -d --wait --wait-timeout 180
lab-test:
	python3 tests/replication/probe.py

performance-test:
	python3 tests/performance/probe.py

failover-up:
	$(FAILOVER_COMPOSE) up -d --wait --wait-timeout 180
failover-test:
	python3 tests/failover/probe.py
failover-stop:
	$(FAILOVER_COMPOSE) down -v

patroni-up:
	$(PATRONI_COMPOSE) up -d --build --wait --wait-timeout 240
patroni-test:
	python3 tests/patroni/probe.py
patroni-stop:
	$(PATRONI_COMPOSE) down -v

slot-loss-up:
	$(SLOT_LOSS_COMPOSE) up -d --wait --wait-timeout 180
slot-loss-test:
	python3 tests/slot_loss/probe.py
slot-loss-stop:
	$(SLOT_LOSS_COMPOSE) down -v

scram-test:
	python3 tests/scram/probe.py
tls-test:
	python3 tests/tls/probe.py

lab-crash-test:
	python3 tests/crash/probe.py

journal-install:
	$(COMPOSE) exec -T postgres psql -X -v ON_ERROR_STOP=1 -U postgres -d analytics -c 'CREATE EXTENSION IF NOT EXISTS dblink; CREATE EXTENSION IF NOT EXISTS lake_replication;'

journal-test:
	python3 tests/journal/probe.py

journal-maintenance-test:
	python3 tests/journal_maintenance/probe.py

transport-test:
	python3 tests/transport/probe.py

publisher-test:
	python3 tests/publisher/probe.py

mutations-test:
	python3 tests/mutations/probe.py

streaming-test:
	python3 tests/streaming/probe.py

lifecycle-fault-test:
	python3 tests/lifecycle/faults.py

admission-test:
	python3 tests/admission/probe.py

lifecycle-test:
	python3 tests/lifecycle/probe.py

lifecycle-upgrade-test:
	python3 tests/lifecycle/probe.py --upgrade

receiver-progress-test:
	$(MAKE) -C extensions/lake_replication generate
	python3 tests/streaming/empty_filtered.py --current-workers --native-bulk

empty-filtered-test:
	$(MAKE) -C extensions/lake_replication generate
	python3 tests/streaming/empty_filtered.py

toast-test:
	python3 tests/toast/probe.py
initial-sync-test:
	python3 tests/initial_sync/probe.py
multi-table-test:
	python3 tests/multi_table/probe.py
auto-schema-test:
	python3 tests/auto_schema/probe.py
schema-evolution-test:
	python3 tests/schema_evolution/probe.py
rebuild-test:
	python3 tests/rebuild/probe.py
supervisor-test:
	python3 tests/supervisor/probe.py
source-continuity-test:
	python3 tests/source_continuity/probe.py
source-endpoints-test:
	python3 tests/source_endpoints/probe.py
iceberg-maintenance-test:
	python3 tests/iceberg_maintenance/probe.py
native-subscription-spike-test:
	python3 tests/native_subscription_spike/probe.py
postgres-integration-test:
	python3 tests/postgres_integration/probe.py
lake-replication-extension:
	$(MAKE) -C extensions/lake_replication generate
lake-replication-extension-test:
	python3 tests/extension/probe.py
install-bundle:
	./deploy/install/build-bundle.sh
install-bundles:
	./deploy/install/build-release.sh
install-bundle-test:
	python3 tests/install/probe.py
qualification-test:
	python3 tests/qualification/probe.py
compatibility-test:
	python3 tests/qualification/compatibility.py
.PHONY: update-filter-test
update-filter-test:
	python3 tests/performance/update_filter_probe.py --cpuset 0-1
lab-logs:
	$(COMPOSE) logs --no-color --tail 200
lab-stop:
	$(COMPOSE) stop

poc-build: upstream-source
	PG_LAKE_REV=$(PG_LAKE_REV) $(POC_COMPOSE) build
poc-up: upstream-source
	PG_LAKE_REV=$(PG_LAKE_REV) $(POC_COMPOSE) up -d --wait --wait-timeout 180
	@echo "Demo console: http://127.0.0.1:8080"
poc-ui:
	$(POC_COMPOSE) up -d --build --no-deps webui
	@echo "Demo console: http://127.0.0.1:8080"
poc-logs:
	$(POC_COMPOSE) logs --no-color --tail 200 -f
poc-stop:
	$(POC_COMPOSE) stop
poc-down:
	$(POC_COMPOSE) down -v
# L0 runs without Docker. Keep the default journal build alongside the native binaries.
.PHONY: check-fast test-native-fast test-snapshot-fast test-streaming-fast test-streaming-disk-race test-security-fast test-recovery-fast test-postgres-fast test-installed-stream-shared test-installed-stream-growth test-installed-stream-disk test-installed-stream-drop test-installed-stream-configured test-installed-stream-pressure test-installed-stream-crash test-installed-streaming test-installed-snapshot-handoff test-installed-snapshot-multi test-installed-snapshot-typed test-installed-snapshot-mixed test-installed-snapshot-fanout test-installed-snapshot-optin test-installed-snapshot-delegated test-installed-snapshot-selfservice test-installed-managed-admin test-installed-trusted-admin test-installed-trusted-spill test-development-iceberg-upgrade test-packaged-iceberg-upgrade test-packaged-development-upgrade test-development-upgrade test-installed-snapshot-large test-installed-snapshot-varied test-installed-snapshot-retry test-installed-m4 test-installed-recovery test-installed-commit-crash test-installed-restore test-installed-iceberg-rebuild test-installed-schema test-installed-schema-recovery test-installed-reader test-integration
check-fast: lake-replication-extension
	python3 extensions/lake_replication/build-native-control.py experiments/wal_direct/install.sql extensions/lake_replication/native-control.sql > /dev/null
	cargo fmt --all -- --check
	cargo test --locked --workspace --quiet
	cargo test --locked --features wal-direct-prototype --bin lake-replication-direct --bin lake-replication-direct-init --quiet
	@set -e; for suite in admission direct_management performance qualification replication security soak streaming support upstream; do \
		echo "Unit tests in tests/$$suite"; \
		python3 -m unittest discover -s tests/$$suite -p 'test_*.py'; \
	done
	sh -n deploy/install/install.sh

test-native-fast: lake-replication-extension
	python3 -m unittest discover -s tests/qualification -p 'test_native_monitor.py'
	python3 -m unittest discover -s tests/admission
	python3 -m unittest discover -s tests/qualification -p 'test_*profile.py'
	cargo test --locked --features wal-direct-prototype --bin lake-replication-direct --bin lake-replication-direct-init

test-snapshot-fast:
	cargo test --locked --features wal-direct-prototype --bin lake-replication-direct-init
	cargo test --locked --bin lake-replication-supervisor native_dispatch

test-streaming-fast:
	cargo test --locked --lib direct_spill
	python3 -m unittest discover -s tests/streaming
	cargo test --locked --features wal-direct-prototype --bin lake-replication-direct

test-streaming-disk-race:
	docker build --no-cache-filter spill-race-test --target spill-race-test -f deploy/install/Dockerfile .

test-security-fast:
	python3 -m unittest discover -s tests/security
	cargo test --locked --workspace credentials

test-recovery-fast:
	cargo test --locked --features wal-direct-prototype --bin lake-replication-direct direct_retry
	python3 -m unittest discover -s tests/direct_management

test-postgres-fast:
	python3 tests/direct_management/fast_postgres.py

# Focused installed checks using the projection runtime and one development archive.
test-installed-stream-shared:
	python3 tests/local_iceberg/managed_stream_shared.py

test-installed-stream-growth:
	python3 tests/local_iceberg/managed_stream_shared.py --incremental

test-installed-stream-disk:
	python3 tests/local_iceberg/managed_stream_pressure.py --exhaust

test-installed-stream-pressure:
	python3 tests/local_iceberg/managed_stream_pressure.py

test-installed-stream-drop:
	python3 tests/local_iceberg/managed_stream_crash.py --drop

test-installed-stream-configured:
	python3 tests/local_iceberg/managed_stream_crash.py --configured
	python3 tests/local_iceberg/managed_stream_crash.py --configured --drop

test-installed-stream-crash:
	python3 tests/local_iceberg/managed_stream_crash.py
	python3 tests/local_iceberg/managed_stream_crash.py --kill-supervisor

test-installed-streaming:
	python3 tests/local_iceberg/managed_native_streaming.py

test-installed-reader:
	python3 tests/local_iceberg/managed_development_reader.py

test-installed-schema:
	python3 tests/local_iceberg/managed_schema_additive.py
	python3 tests/local_iceberg/managed_schema_cutover.py

.PHONY: test-installed-stock test-installed-stock-publication test-installed-stock-pool test-installed-stock-expiry test-installed-stock-outage
test-installed-stock: test-installed-stock-publication test-installed-stock-pool test-installed-stock-expiry test-installed-stock-outage

test-installed-stock-publication:
	python3 tests/local_iceberg/managed_stock_pg_lake.py --additive

test-installed-stock-pool:
	python3 tests/local_iceberg/managed_stock_pool.py

test-installed-stock-expiry:
	python3 tests/local_iceberg/managed_stock_expiry.py

test-installed-stock-outage:
	python3 tests/local_iceberg/managed_schema_outage.py --stock

.PHONY: test-installed-stock-recovery test-installed-stock-crash test-installed-stock-stream-recovery
test-installed-stock-recovery: test-installed-stock-crash test-installed-stock-stream-recovery

test-installed-stock-crash:
	python3 tests/local_iceberg/managed_schema_crash.py --stock

test-installed-stock-stream-recovery:
	python3 tests/local_iceberg/managed_schema_interleaved.py --stock --interrupt

test-installed-schema-recovery:
	python3 tests/local_iceberg/managed_schema_active.py
	python3 tests/local_iceberg/managed_schema_interleaved.py
	python3 tests/local_iceberg/managed_schema_interleaved.py --same-xid
	python3 tests/local_iceberg/managed_schema_interleaved.py --interrupt
	python3 tests/local_iceberg/managed_schema_crash.py
	python3 tests/local_iceberg/managed_schema_contention.py
	python3 tests/local_iceberg/managed_schema_outage.py
	python3 tests/local_iceberg/managed_schema_stream.py

test-installed-snapshot-handoff:
	python3 tests/local_iceberg/managed_snapshot_handoff.py

test-installed-snapshot-multi:
	python3 tests/local_iceberg/managed_snapshot_handoff.py --multi-worker

test-installed-snapshot-typed:
	python3 tests/local_iceberg/managed_snapshot_handoff.py --typed-worker

test-installed-snapshot-mixed:
	python3 tests/local_iceberg/managed_snapshot_handoff.py --mixed-worker

test-installed-snapshot-fanout:
	python3 tests/local_iceberg/managed_snapshot_handoff.py --fanout-worker

test-installed-snapshot-optin:
	python3 tests/local_iceberg/managed_snapshot_handoff.py --optin-worker

test-installed-snapshot-delegated:
	python3 tests/local_iceberg/managed_snapshot_handoff.py --delegated-worker

test-packaged-iceberg-upgrade:
	python3 tests/local_iceberg/managed_iceberg_upgrade.py --packaged

test-development-iceberg-upgrade:
	python3 tests/local_iceberg/managed_iceberg_upgrade.py

test-packaged-development-upgrade:
	sh tests/local_iceberg/development_upgrade.sh "$(LAKE_MANAGED_NATIVE_ARCHIVE)" "$(PUSH_PG_LAKE_IMAGE)" --packaged

test-development-upgrade:
	sh tests/local_iceberg/development_upgrade.sh "$(LAKE_MANAGED_NATIVE_ARCHIVE)" "$(PUSH_PG_LAKE_IMAGE)"

test-installed-trusted-spill:
	python3 tests/local_iceberg/managed_stream_crash.py --configured --drop --trusted-install

test-installed-managed-admin:
	LAKE_FIXTURE_SLOT_WAL_LIMIT=-1 python3 tests/local_iceberg/managed_snapshot_handoff.py --selfservice-worker --aiven-admin

test-installed-trusted-admin:
	python3 tests/local_iceberg/managed_snapshot_handoff.py --selfservice-worker --trusted-install

test-installed-snapshot-selfservice:
	python3 tests/local_iceberg/managed_snapshot_handoff.py --selfservice-worker

test-installed-snapshot-large:
	python3 tests/local_iceberg/managed_snapshot_handoff.py --large-worker

test-installed-snapshot-varied:
	python3 tests/local_iceberg/managed_snapshot_handoff.py --varied-worker

# Uses the full supervisor backoff schedule.
test-installed-snapshot-retry:
	python3 tests/local_iceberg/managed_snapshot_handoff.py --final-retry

test-installed-commit-crash:
	python3 tests/local_iceberg/managed_commit_crash.py --worker-async-defaults --before-feedback
	python3 tests/local_iceberg/managed_commit_crash.py --worker-async-defaults

test-installed-m4:
	python3 tests/local_iceberg/managed_operations.py
	python3 tests/local_iceberg/managed_native_filesystem.py
	python3 tests/local_iceberg/managed_snapshot_handoff.py
	python3 tests/local_iceberg/managed_retention.py

# Temporary object storage interruption and disposable slot loss with a fresh rebuild.
test-installed-recovery:
	python3 tests/local_iceberg/managed_native_outage.py --check-monitor
	python3 tests/local_iceberg/managed_native_slot_loss.py invalidated --rebuild --check-monitor

# Offline copy of both disposable volumes, with a second isolated Compose project.
test-installed-iceberg-rebuild:
	python3 tests/local_iceberg/managed_iceberg_rebuild.py

test-installed-restore:
	python3 tests/local_iceberg/managed_cold_restore.py

# L2 needs an existing archive and pinned local images. Keep the reader run bounded.
test-integration:
	python3 tests/local_iceberg/managed_native.py
	python3 tests/local_iceberg/managed_reader_soak.py --strategy ordered --smoke --statement-snapshot

check:
	python3 -m compileall -q tests/direct_management
	python3 -m unittest discover -s tests/direct_management
	python3 -m unittest discover -s tests/security -p 'test_*.py'
	python3 -m py_compile tests/security/probe_sql.py tests/security/probe_tls.py tests/security/archive_tls_upgrade.py
	python3 -m py_compile tests/security/worker_identity_probe.py
	python3 -m py_compile tests/security/worker_grants_probe.py
	python3 -m py_compile deploy/prepare-upstream.py deploy/pg_lake/patchset.py
	python3 -m unittest discover -s tests/upstream -p 'test_*.py'
	python3 -m compileall -q tests/support
	python3 -m unittest discover -s tests/support -p 'test_*.py'
	python3 -m py_compile tests/replication/probe.py
	python3 -m py_compile tests/performance/probe.py
	python3 -m py_compile tests/performance/update_compare.py
	python3 -m py_compile tests/performance/update_filter_probe.py
	python3 -m unittest discover -s tests/performance -p 'test_*.py'
	python3 -m py_compile tests/crash/probe.py
	python3 -m py_compile tests/journal/probe.py
	python3 -m py_compile tests/transport/probe.py
	python3 -m py_compile tests/publisher/probe.py
	python3 -m py_compile deploy/push/build-bundles.py tests/push_capture/*.py tests/push_replication/*.py tests/local_iceberg/*.py
	python3 -m py_compile tests/mutations/probe.py
	rustfmt --edition 2024 --check tests/admission/staging_budget.rs tests/admission/receiver_progress.rs tests/admission/cycle_timing.rs
	python3 -m py_compile tests/admission/probe.py tests/admission/copy_configuration_compare.py tests/admission/sql_profile_probe.py tests/admission/checkpoint_sql_profile.py tests/admission/query_trace_results.py tests/admission/commit_profile_overlay.py tests/admission/commit_profile_results.py tests/admission/manifest_cleanup_probe.py tests/admission/manifest_cleanup_compare.py tests/admission/manifest_patch_verify.py tests/admission/manifest_count_probe.py tests/admission/managed_cases.py tests/admission/pool_cases.py tests/admission/contention.py tests/admission/staging_budget.py tests/admission/budget_operations.py tests/admission/budget_results.py tests/admission/pressure.py tests/admission/receiver_progress.py tests/admission/receiver_operations.py tests/admission/receiver_results.py tests/admission/cycle_results.py tests/admission/staging_gate.py tests/admission/staging_gate_operations.py tests/admission/staging_gate_results.py
	python3 -m py_compile tests/lifecycle/probe.py tests/lifecycle/cases.py tests/lifecycle/faults.py tests/lifecycle/upgrade.py
	python3 -m py_compile tests/streaming/probe.py tests/streaming/empty_filtered.py
	python3 -m unittest discover -s tests/streaming -p 'test_*.py'
	python3 -m py_compile tests/toast/probe.py
	python3 -m py_compile tests/initial_sync/probe.py
	python3 -m py_compile tests/multi_table/probe.py
	python3 -m py_compile tests/auto_schema/probe.py
	python3 -m py_compile tests/schema_evolution/probe.py
	python3 -m py_compile tests/rebuild/probe.py
	python3 -m py_compile tests/supervisor/probe.py
	python3 -m py_compile tests/source_continuity/probe.py
	python3 -m py_compile tests/source_endpoints/probe.py
	python3 -m py_compile tests/failover/probe.py
	python3 -m py_compile tests/patroni/probe.py
	python3 -m py_compile tests/slot_loss/probe.py
	python3 -m py_compile tests/scram/probe.py
	python3 -m py_compile tests/tls/probe.py
	python3 -m py_compile tests/journal_maintenance/probe.py
	python3 -m py_compile tests/iceberg_maintenance/probe.py
	python3 -m py_compile tests/native_subscription_spike/probe.py
	python3 -m py_compile tests/postgres_integration/probe.py
	python3 -m py_compile tests/extension/probe.py
	python3 -m py_compile tests/install/probe.py
	python3 -m py_compile tests/qualification/probe.py tests/qualification/runtime.py tests/qualification/storage.py tests/qualification/storage_preflight.py tests/qualification/prerequisite.py
	python3 -m py_compile tests/qualification/slot_cleanup.py
	python3 -m unittest discover -s tests/qualification -p 'test_*.py'
	python3 -m py_compile tests/soak/probe.py tests/soak/model.py tests/soak/maintenance.py tests/soak/observe_references.py deploy/soak/run.py
	python3 -m unittest discover -s tests/soak -p 'test_*.py'
	python3 -m py_compile tests/qualification/compatibility.py tests/qualification/recovery.py tests/qualification/tls.py tests/qualification/security.py deploy/install/third-party-licenses.py
	$(MAKE) -C extensions/lake_replication generate
	python3 -m unittest discover -s tests/admission -p 'test_*.py'
	! grep -q '0032_independent_insert_groups.sql' extensions/lake_replication/lake_replication--0.1.0-beta.4.sql
	grep -q '0032_independent_insert_groups.sql' extensions/lake_replication/lake_replication--0.1.0-beta.5.sql
	! grep -q '0033_delete_key_filter.sql' extensions/lake_replication/lake_replication--0.1.0-beta.4.sql
	grep -q '0033_delete_key_filter.sql' extensions/lake_replication/lake_replication--0.1.0-beta.5.sql
	! grep -q '0034_update_row_conversion.sql' extensions/lake_replication/lake_replication--0.1.0-beta.4.sql
	grep -q '0034_update_row_conversion.sql' extensions/lake_replication/lake_replication--0.1.0-beta.5.sql
	! grep -q '0031_jsonb_wire_values.sql' extensions/lake_replication/lake_replication--0.1.0-beta.4.sql
	grep -q '0031_jsonb_wire_values.sql' extensions/lake_replication/lake_replication--0.1.0-beta.5.sql
	! grep -q '0016_observability.sql' extensions/lake_replication/lake_replication--0.1.0.sql
	! grep -q '0017_common_parameterized_types.sql' extensions/lake_replication/lake_replication--0.1.0.sql
	! grep -q '0018_postgres_integration.sql' extensions/lake_replication/lake_replication--0.1.0.sql
	! grep -q '0019_connection_credentials.sql' extensions/lake_replication/lake_replication--0.1.0.sql
	! grep -q '0022_empty_filtered_transactions.sql' extensions/lake_replication/lake_replication--0.1.0.sql
	! grep -q '0020_set_based_apply.sql' extensions/lake_replication/lake_replication--0.1.0.sql
	grep -q '0016_observability.sql' extensions/lake_replication/lake_replication--0.1.0--0.1.0-beta.1.sql
	grep -q '0017_common_parameterized_types.sql' extensions/lake_replication/lake_replication--0.1.0--0.1.0-beta.1.sql
	grep -q '0018_postgres_integration.sql' extensions/lake_replication/lake_replication--0.1.0--0.1.0-beta.1.sql
	grep -q '0019_connection_credentials.sql' extensions/lake_replication/lake_replication--0.1.0--0.1.0-beta.1.sql
	grep -q '0022_empty_filtered_transactions.sql' extensions/lake_replication/lake_replication--0.1.0-beta.1--0.1.0-beta.2.sql
	grep -q '0020_set_based_apply.sql' extensions/lake_replication/lake_replication--0.1.0--0.1.0-beta.1.sql
	grep -q 'CREATE OR REPLACE FUNCTION lake_replication.register_type_contract' extensions/lake_replication/lake_replication--0.1.0--0.1.0-beta.1.sql
	grep -q 'CREATE OR REPLACE FUNCTION lake_replication.ensure_iceberg_destination' extensions/lake_replication/lake_replication--0.1.0--0.1.0-beta.1.sql
	grep -q 'CREATE OR REPLACE FUNCTION lake_replication.reconcile_relation_schema' extensions/lake_replication/lake_replication--0.1.0--0.1.0-beta.1.sql
	grep -q 'pg_extension_config_dump' extensions/lake_replication/lake_replication--0.1.0-beta.1.sql
	grep -q 'CREATE TABLE lake_replication.worker_launch_config' extensions/lake_replication/lake_replication--0.1.0-beta.1.sql
	grep -q "LOAD 'lake_replication'" extensions/lake_replication/lake_replication--0.1.0--0.1.0-beta.1.sql
	python3 -m unittest discover -s tests/replication -p 'test_*.py'
	cargo fmt --all -- --check
	cargo test --workspace
	$(COMPOSE) config --quiet
	$(FAILOVER_COMPOSE) config --quiet
	$(PATRONI_COMPOSE) config --quiet
	$(SLOT_LOSS_COMPOSE) config --quiet
	AUTH_LAB_ADMIN_PASSWORD=check AUTH_LAB_SOURCE_PASSWORD=check $(SCRAM_COMPOSE) config --quiet
	TLS_LAB_ADMIN_PASSWORD=check TLS_LAB_SOURCE_PASSWORD=check $(TLS_COMPOSE) config --quiet
	$(POC_COMPOSE) config --quiet
	QUALIFICATION_SOURCE_IMAGE=check QUALIFICATION_DESTINATION_IMAGE=check QUALIFICATION_STORAGE_IMAGE=check QUALIFICATION_STORAGE_INIT_IMAGE=check QUAL_ADMIN_PASSWORD=check QUAL_SOURCE_PASSWORD=check QUAL_ROTATED_SOURCE_PASSWORD=check-rotated $(QUALIFICATION_COMPOSE) config --quiet
	bash -n deploy/local/wal-disk-entrypoint.sh
	sh -n deploy/install/build-current-beta5-refresh.sh
	PUSH_PG_LAKE_IMAGE=check PUSH_STORAGE_IMAGE=check PUSH_STORAGE_INIT_IMAGE=check docker compose -f deploy/local/compose.yml config --quiet
	@set -e; for overlay in limits wal-retention wal-disk pgdata-disk remote-pull; do PUSH_PG_LAKE_IMAGE=check PUSH_STORAGE_IMAGE=check PUSH_STORAGE_INIT_IMAGE=check docker compose -f deploy/local/compose.yml -f deploy/local/$$overlay.compose.yml config --quiet; done

# Opt-in private push prototypes; these never build/pull images implicitly.
.PHONY: push-prototype-test push-native-fault-test push-publisher-fault-test push-benchmark
PUSH_PROBES ?= live ddl_snapshots schema_history schema_descriptors schema_native schema_audit schema_destination_history schema_destination_admission schema_destination_publish schema_live schema_managed schema_mutations schema_empty_snapshot lifecycle lease_cleanup locations snapshot online_snapshot snapshot_limits scalars mutations reference grouped progress chunks toast_keys spill disk_full retention upload_budget telemetry roles maintenance outages credentials storage_credentials managed
push-prototype-test:
	@set -e; for probe in $(PUSH_PROBES); do python3 tests/push_capture/$$probe.py; done
	python3 tests/push_replication/probe.py
PUSH_NATIVE_PROBES ?= native_faults snapshot_faults grouped_faults progress_faults schema_capture_faults
push-native-fault-test:
	@set -e; for probe in $(PUSH_NATIVE_PROBES); do python3 tests/push_capture/$$probe.py; done
push-publisher-fault-test:
	python3 tests/push_capture/publisher_faults.py
	python3 tests/push_capture/schema_publisher_faults.py
.PHONY: push-logical-compatibility-test
push-logical-compatibility-test:
	python3 tests/push_capture/logical_compatibility.py

push-benchmark:
	python3 tests/push_capture/benchmark.py

.PHONY: push-schema-feasibility-test
push-schema-feasibility-test:
	python3 tests/push_capture/schema_feasibility.py

.PHONY: push-build-bundles push-package-test
push-build-bundles:
	python3 deploy/push/build-bundles.py
push-package-test:
	python3 tests/push_capture/packaging.py

.PHONY: local-iceberg-test
local-iceberg-test:
	python3 tests/local_iceberg/probe.py

.PHONY: local-iceberg-fault-test
local-iceberg-fault-test:
	python3 tests/local_iceberg/faults.py

.PHONY: local-iceberg-recovery-test local-iceberg-contention-test local-iceberg-benchmark
local-iceberg-recovery-test:
	python3 tests/local_iceberg/recovery.py
local-iceberg-contention-test:
	python3 tests/local_iceberg/contention.py
local-iceberg-benchmark:
	python3 tests/local_iceberg/benchmark.py

.PHONY: local-iceberg-outage-test local-iceberg-coalescing-test
local-iceberg-outage-test:
	python3 tests/local_iceberg/outages.py
local-iceberg-coalescing-test:
	python3 tests/local_iceberg/coalescing.py

.PHONY: local-iceberg-logical-regression-test
local-iceberg-logical-regression-test:
	python3 tests/local_iceberg/logical_regressions.py

.PHONY: local-iceberg-maintenance-test
local-iceberg-maintenance-test:
	python3 tests/local_iceberg/maintenance.py

.PHONY: local-iceberg-types-test local-iceberg-resource-budget-test local-iceberg-suite
local-iceberg-types-test:
	python3 tests/local_iceberg/scalar_types.py
local-iceberg-resource-budget-test:
	python3 tests/local_iceberg/resource_budget.py
local-iceberg-suite:
	@set -e; for probe in probe recovery contention outages maintenance scalar_types coalescing coalescing_followup resource_budget insert_groups wal_retention delete_filter; do python3 tests/local_iceberg/$$probe.py; done

.PHONY: local-iceberg-insert-groups-test local-iceberg-capacity local-iceberg-wal-retention-test local-iceberg-wal-disk-test local-iceberg-pgdata-disk-test
local-iceberg-insert-groups-test:
	python3 tests/local_iceberg/insert_groups.py
local-iceberg-capacity:
	python3 tests/local_iceberg/capacity.py
local-iceberg-wal-retention-test:
	python3 tests/local_iceberg/wal_retention.py
local-iceberg-wal-disk-test:
	python3 tests/local_iceberg/wal_disk.py
local-iceberg-pgdata-disk-test:
	python3 tests/local_iceberg/pgdata_disk.py

.PHONY: local-iceberg-pull-compare
local-iceberg-pull-compare:
	python3 tests/local_iceberg/pull_compare.py

.PHONY: local-iceberg-delete-filter-test local-iceberg-delete-filter-compare local-iceberg-publication-profile
local-iceberg-delete-filter-test:
	python3 tests/local_iceberg/delete_filter.py
local-iceberg-delete-filter-compare:
	python3 tests/local_iceberg/delete_filter_compare.py
local-iceberg-publication-profile:
	python3 tests/local_iceberg/publication_profile.py

.PHONY: local-iceberg-coalescing-followup-test
local-iceberg-coalescing-followup-test:
	python3 tests/local_iceberg/coalescing_followup.py

.PHONY: local-iceberg-update-conversion-test local-iceberg-update-stream-test local-iceberg-update-conversion-compare
local-iceberg-update-conversion-test:
	python3 tests/local_iceberg/update_conversion.py
local-iceberg-update-stream-test:
	python3 tests/local_iceberg/update_conversion_stream.py
local-iceberg-update-conversion-compare:
	python3 tests/local_iceberg/update_conversion_compare.py

.PHONY: local-iceberg-wal-direct-test local-iceberg-wal-direct-compare local-iceberg-wal-direct-coalescing-test
local-iceberg-wal-direct-test:
	python3 tests/local_iceberg/wal_direct.py
local-iceberg-wal-direct-compare:
	python3 tests/local_iceberg/wal_direct_compare.py

local-iceberg-wal-direct-coalescing-test:
	python3 tests/local_iceberg/wal_direct_coalescing.py

.PHONY: local-iceberg-wal-direct-snapshot-test
local-iceberg-wal-direct-snapshot-test:
	python3 tests/local_iceberg/wal_direct_snapshot.py

.PHONY: local-iceberg-wal-direct-streaming-test
local-iceberg-wal-direct-streaming-test:
	python3 tests/local_iceberg/wal_direct_streaming.py

.PHONY: local-iceberg-wal-direct-contract-test
local-iceberg-wal-direct-contract-test:
	python3 tests/local_iceberg/direct_contract_recovery.py

.PHONY: local-iceberg-wal-direct-outages-test
local-iceberg-wal-direct-outages-test:
	python3 tests/local_iceberg/wal_direct_outages.py

.PHONY: local-iceberg-wal-direct-sizing
local-iceberg-wal-direct-sizing:
	python3 tests/local_iceberg/wal_direct_sizing.py --phase sustained --engine-budget expanded

.PHONY: local-iceberg-wal-direct-profile local-iceberg-wal-direct-maintenance
local-iceberg-wal-direct-profile:
	python3 tests/local_iceberg/wal_direct_profile.py --windows 32
local-iceberg-wal-direct-maintenance:
	python3 tests/local_iceberg/wal_direct_maintenance.py --transactions 3000

.PHONY: local-iceberg-wal-direct-retry-test
local-iceberg-wal-direct-retry-test:
	python3 tests/local_iceberg/wal_direct_retry.py

.PHONY: local-iceberg-wal-direct-prelock-test
local-iceberg-wal-direct-prelock-test:
	python3 tests/local_iceberg/wal_direct_prelock.py

.PHONY: local-iceberg-wal-direct-stages
local-iceberg-wal-direct-stages:
	python3 tests/local_iceberg/wal_direct_stages.py

.PHONY: local-iceberg-wal-direct-selective-stats-test
local-iceberg-wal-direct-selective-stats-test:
	python3 tests/local_iceberg/wal_direct_selective_stats.py
