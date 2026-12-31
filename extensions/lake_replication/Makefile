EXTENSION = lake_replication
MODULE_big = lake_replication
OBJS = lake_replication.o insert_grouping.o
BASELINE_VERSION = 0.1.0
PREVIOUS_VERSION = 0.1.0-beta.1
FROZEN_VERSION = 0.1.0-beta.2
EXTVERSION = 0.1.0-beta.5
ADMISSION_VERSION = 0.1.0-beta.4
BULK_VERSION = 0.1.0-beta.3
ALL_MIGRATIONS = $(sort $(wildcard ../../migrations/[0-9][0-9][0-9][0-9]_*.sql))
PIPELINE_MIGRATIONS = ../../migrations/0026_split_checkpoints.sql ../../migrations/0027_chunk_staging.sql ../../migrations/0028_initial_copy_leases.sql ../../migrations/0029_source_tls_policy.sql ../../migrations/0030_update_key_filter.sql ../../migrations/0031_jsonb_wire_values.sql ../../migrations/0032_independent_insert_groups.sql ../../migrations/0033_delete_key_filter.sql ../../migrations/0034_update_row_conversion.sql ../../migrations/0035_journal_target_ownership.sql ../../migrations/0036_native_ownership.sql ../../migrations/0037_worker_credential_scope.sql
ADMISSION_MIGRATIONS = $(filter-out $(PIPELINE_MIGRATIONS),$(ALL_MIGRATIONS))
ADMISSION_MIGRATION = ../../migrations/0025_staging_and_journal_admission.sql
BULK_MIGRATIONS = $(filter-out $(ADMISSION_MIGRATION),$(ADMISSION_MIGRATIONS))
BULK_MIGRATION = ../../migrations/0024_bulk_admission.sql
MIGRATIONS = $(filter-out $(BULK_MIGRATION),$(BULK_MIGRATIONS))
EXTENSION_METADATA = extension-config-dump.sql
PIPELINE_METADATA = extension-config-dump-beta5.sql
PREVIOUS_UPGRADES = ../../migrations/0016_observability.sql \
	../../migrations/0017_common_parameterized_types.sql \
	../../migrations/0018_postgres_integration.sql \
	../../migrations/0019_connection_credentials.sql \
	../../migrations/0020_set_based_apply.sql \
	../../migrations/0021_initial_sync_recovery.sql
UPGRADE_MIGRATIONS = ../../migrations/0022_empty_filtered_transactions.sql \
	../../migrations/0023_base_worker_lifecycle.sql
BASELINE_MIGRATIONS = $(filter-out $(PREVIOUS_UPGRADES) $(UPGRADE_MIGRATIONS),$(MIGRATIONS))
PREVIOUS_MIGRATIONS = $(filter-out $(UPGRADE_MIGRATIONS),$(MIGRATIONS))
BASELINE_SQL = $(EXTENSION)--$(BASELINE_VERSION).sql
PREVIOUS_SQL = $(EXTENSION)--$(PREVIOUS_VERSION).sql
CURRENT_SQL = $(EXTENSION)--$(FROZEN_VERSION).sql
PREVIOUS_UPGRADE_SQL = $(EXTENSION)--$(BASELINE_VERSION)--$(PREVIOUS_VERSION).sql
UPGRADE_SQL = $(EXTENSION)--$(PREVIOUS_VERSION)--$(FROZEN_VERSION).sql
BASELINE_UPGRADE_SQL = $(EXTENSION)--$(BASELINE_VERSION)--$(FROZEN_VERSION).sql
BULK_SQL = $(EXTENSION)--$(BULK_VERSION).sql
BULK_UPGRADE_SQL = $(EXTENSION)--$(FROZEN_VERSION)--$(BULK_VERSION).sql
ADMISSION_SQL = $(EXTENSION)--$(ADMISSION_VERSION).sql
ADMISSION_UPGRADE_SQL = $(EXTENSION)--$(BULK_VERSION)--$(ADMISSION_VERSION).sql
PIPELINE_SQL = $(EXTENSION)--$(EXTVERSION).sql
PIPELINE_UPGRADE_SQL = $(EXTENSION)--$(ADMISSION_VERSION)--$(EXTVERSION).sql
DATA_built = $(PIPELINE_SQL) $(PIPELINE_UPGRADE_SQL) $(ADMISSION_SQL) $(ADMISSION_UPGRADE_SQL) $(BULK_SQL) $(BULK_UPGRADE_SQL) $(BASELINE_SQL) $(PREVIOUS_SQL) $(CURRENT_SQL) $(PREVIOUS_UPGRADE_SQL) $(UPGRADE_SQL) $(BASELINE_UPGRADE_SQL)
PG_CONFIG ?= pg_config
PG_CPPFLAGS += -I$(shell $(PG_CONFIG) --includedir)
SHLIB_LINK += -lpq


.PHONY: generate
generate: $(DATA_built)

$(DATA_built): Makefile

$(BASELINE_SQL): build-extension-sql.sh $(BASELINE_MIGRATIONS)
	./build-extension-sql.sh $@ $(BASELINE_MIGRATIONS)

$(PREVIOUS_SQL): build-extension-sql.sh $(PREVIOUS_MIGRATIONS) $(EXTENSION_METADATA)
	./build-extension-sql.sh $@ $(PREVIOUS_MIGRATIONS) $(EXTENSION_METADATA)

$(CURRENT_SQL): build-extension-sql.sh $(MIGRATIONS) $(EXTENSION_METADATA)
	./build-extension-sql.sh $@ $(MIGRATIONS) $(EXTENSION_METADATA)

$(PREVIOUS_UPGRADE_SQL): build-extension-sql.sh $(PREVIOUS_UPGRADES) $(EXTENSION_METADATA)
	./build-extension-sql.sh $@ $(PREVIOUS_UPGRADES) $(EXTENSION_METADATA)

$(UPGRADE_SQL): build-extension-sql.sh $(UPGRADE_MIGRATIONS)
	./build-extension-sql.sh $@ $(UPGRADE_MIGRATIONS)

$(BASELINE_UPGRADE_SQL): build-extension-sql.sh $(PREVIOUS_UPGRADES) $(UPGRADE_MIGRATIONS) $(EXTENSION_METADATA)
	./build-extension-sql.sh $@ $(PREVIOUS_UPGRADES) $(UPGRADE_MIGRATIONS) $(EXTENSION_METADATA)

$(BULK_SQL): build-extension-sql.sh $(BULK_MIGRATIONS) $(EXTENSION_METADATA)
	./build-extension-sql.sh $@ $(BULK_MIGRATIONS) $(EXTENSION_METADATA)

$(BULK_UPGRADE_SQL): build-extension-sql.sh $(BULK_MIGRATION)
	./build-extension-sql.sh $@ $(BULK_MIGRATION)

$(ADMISSION_SQL): build-extension-sql.sh $(ADMISSION_MIGRATIONS) $(EXTENSION_METADATA)
	./build-extension-sql.sh $@ $(ADMISSION_MIGRATIONS) $(EXTENSION_METADATA)

$(ADMISSION_UPGRADE_SQL): build-extension-sql.sh $(ADMISSION_MIGRATION)
	./build-extension-sql.sh $@ $(ADMISSION_MIGRATION)

$(PIPELINE_SQL): build-extension-sql.sh $(ALL_MIGRATIONS) $(PIPELINE_METADATA)
	./build-extension-sql.sh $@ $(ALL_MIGRATIONS) $(PIPELINE_METADATA)

$(PIPELINE_UPGRADE_SQL): build-extension-sql.sh $(PIPELINE_MIGRATIONS)
	./build-extension-sql.sh $@ $(PIPELINE_MIGRATIONS)

EXTRA_CLEAN = $(DATA_built)

ifneq ($(filter-out generate,$(MAKECMDGOALS)),)
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else ifeq ($(MAKECMDGOALS),)
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
endif

lake_replication.o lake_replication.bc: secure_log.h source_tls.h
