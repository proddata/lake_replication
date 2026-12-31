# pg_lake prerequisite for the beta

The lake-replication-local-catalog-v2 prerequisite combines the earlier manifest
cleanup with statement-snapshot support for dedicated read-only mirror sessions.
Configure that behavior on the mirror reader login as described in the managed
direct guide. Other sessions retain pg_lake's existing snapshot selection.

The installer checks the combined patch and all affected source files. Use pg_lake
revision 8180647d4535fdb1ed223f92f301ba6094a8ec3e for the pilot. The historical
manifest-cleanup-v1 results remain tied to their original candidate and workflow.

## Build the prerequisite image

Start with the source-pinned PostgreSQL 18 / pg_lake prerequisite image built by
this repository. Then build the runtime layer:

```sh
docker build --build-arg BASE_IMAGE=pg-lake-qualification-base:8180647d4535 \
  --tag pg-lake-runtime:beta5 deploy/pg_lake
```

The installer verifies the source revision, checks all affected source hashes,
rejects unrelated parent-tree changes, and rebuilds both `pg_lake_iceberg` and
`pg_lake_table` before installing either library. Rebuilding both is required
because they share an internal struct. The engine and DuckDB are unchanged.
The image contains the pg_lake prerequisite; install the lake_replication
release archive separately. This image is not a running database deployment.

Release archives contain this directory as `PG_LAKE_PREREQUISITE/`, including
the installer, patch, manifest and Dockerfile. From an unpacked archive, use
that directory as the Docker build context, or run
`python3 PG_LAKE_PREREQUISITE/patchset.py install --source /path/to/pg_lake`.
No remote source fetch is performed by the patchset tool.

Qualification builds this layer automatically over its verified upstream cache.
Its separate image identity includes the immutable upstream image ID and every
patchset input. Restoring the original cache does not imply that the patched
runtime was qualified. Qualification records both identities and verifies the
installed libraries against the marker before using the image. The historical
guarded/minimal diagnostics explicitly retain their original upstream base.

## Apply to an existing source build

Inspect an offline source tree first:

```sh
python3 deploy/pg_lake/patchset.py check --source /path/to/pg_lake
```

`state: before` means the expected original files; `state: after` means the exact
patch is already present. Any unsupported, modified or mixed state is rejected.
To apply sources without building or installing:

```sh
python3 deploy/pg_lake/patchset.py apply --source /path/to/pg_lake
```

For a host installation, stop PostgreSQL and its workers, retain the previous
libraries for rollback, and run the following as the installation owner, with
the intended PostgreSQL 18 `pg_config` on `PATH`:

```sh
python3 deploy/pg_lake/patchset.py install --source /path/to/pg_lake --jobs 2
```

Restart PostgreSQL after both libraries have been installed. Replace both
libraries together on rollback too; do not mix the internal layouts or replace
libraries underneath running backends. No extension SQL upgrade is required.

The installed marker is
`$(pg_config --sharedir)/pg_lake/lake-replication-patchset.json`. It records the
patchset, exact upstream revision, manifest/patch checksums and both library
checksums. An upstream commit alone does not identify this runtime. The
upstream submodule remains unchanged; this local patchset can be removed when
an upstream revision containing an equivalent reviewed fix is qualified.

## Verify an installed profile

Run the following inside the unpacked bundle to check the pilot profile.
Use `--profile default` for the original v2 runtime. Select the PostgreSQL
installation with `PG_CONFIG` if it is outside PATH.

    python3 PG_LAKE_PREREQUISITE/patchset.py verify --profile ordered-projection

This read-only command requires no source checkout or running database. It
checks the installed marker against the bundle and rehashes both libraries.
Keep the JSON output with deployment records. Protect the marker and compare
the reported hashes to a trusted build record when verifying provenance.
Restart PostgreSQL after a library change and verify settings in fresh
authenticated sessions. Files on disk cannot identify code already loaded
in a backend.

## Install the ordered projection candidate

This optional candidate uses the same manifest cleanup and reader snapshot as
v2. It projects file statistics for a result scan of an internal Iceberg table
when the native pruner references only the first column, a bigint named id.
Other scans retain the full loader. The scan still takes the native update lock
and all original file-row locks and uses the same snapshot for both pruning
passes. The candidate accepts only upstream revision
8180647d4535fdb1ed223f92f301ba6094a8ec3e and verifies all patched source hashes.

From the unpacked archive, build the candidate over a clean pinned pg_lake
build base.

    docker build -f PG_LAKE_PREREQUISITE/Dockerfile.ordered-projection \
      --build-arg BASE_IMAGE=pg-lake-qualification-base:8180647d4535 \
      -t pg-lake-runtime:ordered-projection PG_LAKE_PREREQUISITE

For host installation, follow the stop, backup, build and restart procedure
above and add --profile ordered-projection to the installer command. Use a
fresh pinned source tree. The standard marker identifies the selected profile,
patch and both rebuilt libraries. Retain the prior pair and marker for rollback.

After installing and verifying the marker, an administrator can select the
projection for the dedicated ordered publisher login in its database.

    ALTER ROLE orders_worker IN DATABASE application SET lake_direct.selective_stats = on;

Reconnect the managed worker to apply the role default. This boolean setting
defaults to off, and changing it requires superuser privileges. Keep it off for
reader, journal and grouped worker sessions. To restore full statistics for
that publisher, reset the role setting and reconnect the managed worker.
Qualification of the installable candidate is tracked in the native roadmap.

## Check reader retention

A reader may need an old file after snapshot expiration. Give the maintenance
role an orphan-file retention period longer than the maximum reader
transaction lifetime, including a safety margin. Account for idle time and
other readers of the same catalog. The local upstream default was ten days.

For manual maintenance, run the [psql check](check-reader-retention.sql)
and the command in the same backend. This example assumes the longest
transaction plus margin is 900 seconds. Use a direct maintenance connection.

```sh
psql -X -v max_reader_seconds=900 \
  -f deploy/pg_lake/check-reader-retention.sql \
  -c 'VACUUM orders_mirror.orders'
```

The script stops psql if the budget is missing, invalid or nonpositive,
or if the current session's `pg_lake_engine.orphaned_file_retention_period`
is at or below the budget. It makes no configuration changes. It cannot
check another maintenance session, background worker, reader timeout or
bucket lifecycle rule. Review those separately. [Stock cleanup test](../../docs/qualification/stock-expiry.md)
