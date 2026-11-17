# Selective mutation statistics experiment

This optional child of the coordinated v14 runtime reduces the statistics
returned and decoded by result-relation file-catalog scans. It does not cache
metadata or remove any of the original file-row locks. The pinned vendor
checkout, release prerequisite and packaged defaults are unchanged.

The native pruner's expression walker identifies ordinary scalar attributes in
the mutation restrictions. The loader retains statistics for their registered
Iceberg field IDs. The selection is inside the existing statistics join;
outer joins still retain files with missing statistics, and partition metadata
is unchanged. Full and partial pruning use the existing implementations.
Constant/no-column filters, system/whole-row attributes, unsupported types and
more than 32 referenced variables fall back to the full statistics load.
Read-only scans and COMMIT metadata reads keep their original path.

Build and select the private runtime:

```sh
docker build -f experiments/wal_direct/selective_stats/Dockerfile \
  -t lake-local-iceberg:wal-direct-selective-v16 .
export PUSH_PG_LAKE_IMAGE=lake-local-iceberg:wal-direct-selective-v16
export PUSH_STORAGE_IMAGE=lake-replication-fixture-minio:0d7408fc9969-033deb905017-arm64
export PUSH_STORAGE_INIT_IMAGE=lake-replication-fixture-mc:b00526b153a3-033deb905017-arm64
export WAL_DIRECT_PRELOCK=1 WAL_DIRECT_SELECTIVE_STATS=1
make local-iceberg-wal-direct-selective-stats-test
```

The direct fixture verifies the image marker and sets the private database
parameter `lake_direct.selective_stats='on'` before opening publishing sessions.
This is an experimental custom parameter, not a supported subscription option.
Without it, the library takes the original path. `lake_direct.stats_trace='on'`
logs selected-field and returned-row counts for correctness diagnostics only;
performance runs leave that trace off.

Run independent managed journal regressions with the optimization enabled:

```sh
python3 tests/local_iceberg/wal_direct_selective_journal.py --case types
python3 tests/local_iceberg/wal_direct_selective_journal.py --case full
python3 tests/local_iceberg/wal_direct_selective_journal.py --case lifecycle
```

Also run direct coalescing, streaming, snapshot, retry and native-prelock
fixtures. For real server-crash tests, build the same Dockerfile with
`--build-arg BASE_IMAGE=lake-local-iceberg-faults:wal-direct-prelock-v14`
and select the resulting **test-only fault image**. Run the three streaming
crash points documented by the existing streaming fixture.

For fixed-batch performance, compare `wal_direct_profile.py --windows 8` on
fresh volumes, with v14 and `WAL_DIRECT_SELECTIVE_STATS` unset as the baseline.
Use three sequential pairs, reversing order in the middle pair. Do not run
competing fixtures. Native autovacuum is off in this profile; manual VACUUM
separates the before/after phases. This is not a sustained-capacity test.

For native attribution, build `Dockerfile.profile` over v16 and use
`wal_direct_stages.py --windows 8 --mode enabled`. It adapts a private copy of
the [stage profiler](../stage_profile/README.md) so both full and selective
loads are counted once at the shared loader. The diagnostic image is separate
from uninstrumented performance runs. Source hashes and the installed library
hash are recorded in `/usr/share/pg_lake/lake-direct-selective-stats.json`.

Only after correctness/recovery and short comparisons, repeat the sequential
15-minute maintenance tests:

```sh
python3 tests/local_iceberg/wal_direct_maintenance.py \
  --transactions 5400 --interval .16666666666666666
python3 tests/local_iceberg/wal_direct_maintenance.py \
  --transactions 7200 --interval .125
```

See the [results and limitations](../../../docs/performance/wal-direct-selective-stats.md).

`summarize.py manifest.json --output summary.json` derives a compact record.
The manifest contains `runs`, each with `path` to `results.json`, `kind`
(`functional`, `regression`, `profile`, `diagnostic` or `maintenance`) and a
boolean `candidate`; profile entries also have `round` 1–3. An optional
`raw_archive` object records artifact location, availability and digest. It
retains failed maintenance outcomes separately from completed-workload CPU
totals and rejects incomplete correctness/profile runs. Raw sources, per-window
counters and logs belong in the external run archive.
