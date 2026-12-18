# Native stage profiling

This is a diagnostic child of the coordinated direct runtime. It preserves the
native function signatures and calls their original implementations, with
opt-in PostgreSQL-backend process-CPU and monotonic elapsed timers. No vendor
checkout, release prerequisite or default installation is patched.

Counters distinguish catalog loading/pruning, native metadata changes,
copy-on-write deletion, CSV row/buffer/startup/shutdown work, JSON row
reconstruction, engine connection/dispatch and result waits. Self counters
subtract nested instrumented stages. Inclusive times overlap and must not be
summed. The whole-backend timer begins inside publication and ends on backend
exit after COMMIT; parsing the incoming request before that point is excluded.
Other PostgreSQL processes, engine CPU and storage CPU are outside these
backend counters. Existing cgroup observations remain separate.

For an offered-load run with native maintenance, build this image with
`--build-arg BASE_IMAGE=lake-local-iceberg:wal-direct-read-snapshot-v17`.
Pass the child tag as `--profile-image` to `wal_direct_late_job.py`, keeping
`PUSH_PG_LAKE_IMAGE` set to the baseline tag. Use the 3 GiB control as the
baseline and pass `--engine-memory-mib 3072`. The loader checks the parent
image layers, samples around minutes 10 and 50 and writes
`profile-summary.json`. Use `--smoke` to check two abbreviated windows.
The offered-load mode reports at transaction commit so the persistent backend
can measure successive batches. For selective statistics builds, the catalog
count is the number of entries returned by the shared loader, including
repeated loads. The count excludes rows filtered out within the SQL executor.

Build the optional image:

```sh
docker build -f experiments/wal_direct/stage_profile/Dockerfile \
  -t lake-local-iceberg:wal-direct-stages-v15 .
```

Select the pinned storage images used by the direct fixtures and set
`WAL_DIRECT_PRELOCK=1`. Run fixed prequeued batches on fresh private volumes:

```sh
PUSH_PG_LAKE_IMAGE=lake-local-iceberg:wal-direct-prelock-v14 \
  python3 tests/local_iceberg/wal_direct_stages.py --windows 8 --mode baseline
PUSH_PG_LAKE_IMAGE=lake-local-iceberg:wal-direct-stages-v15 \
  python3 tests/local_iceberg/wal_direct_stages.py --windows 8 --mode disabled
PUSH_PG_LAKE_IMAGE=lake-local-iceberg:wal-direct-stages-v15 \
  python3 tests/local_iceberg/wal_direct_stages.py --windows 8 --mode enabled
```

Repeat three times, rotating order as baseline/disabled/enabled,
disabled/enabled/baseline, then enabled/baseline/disabled. Run no competing
qualification. The source hash guard and runtime-library markers reject an
unrecognized build. Each fixture checks exact rows, checkpoint preservation
through compaction, one publication per batch, no OOM kills and stage coverage.

The private JSON conversion wrapper calls the original `jsonb_populate_record`
with the same function-call frame, preserving polymorphic row types and SQL
NULL behavior. It replaces that function name only in the disposable fixture's
original apply function. Both disabled and enabled cases use the wrapper; the
uninstrumented baseline does not. A type/null/precision/escaping check runs
before measurement. SQL entry points are private and never installed by the
production extension. A discarded fmgr-hook experiment is not in this image.

The baseline uses the original native library. Disabled mode records the
whole backend but skips stage clocks. Enabled mode records stage clocks;
compare all three to characterize diagnostic overhead. Per-window raw records,
logs and captured source inputs belong in run-artifact storage. Create a compact
summary in chronological rotated-round order with:

```sh
python3 experiments/wal_direct/stage_profile/summarize.py \
  --output /tmp/native-stage-summary.json \
  /path/to/round1-baseline/results.json /path/to/round1-disabled/results.json \
  /path/to/round1-enabled/results.json /path/to/round2-disabled/results.json \
  /path/to/round2-enabled/results.json /path/to/round2-baseline/results.json \
  /path/to/round3-enabled/results.json /path/to/round3-baseline/results.json \
  /path/to/round3-disabled/results.json
```

CSV byte counts include headers/newlines and describe logical temporary output,
not physical disk I/O. Constructor/destructor bookkeeping beyond the measured
CSV callbacks remains unattributed. Engine CSV parsing, Parquet encoding,
statistics and object-store work are not separated internally. A low measured
formatting cost does not establish that every possible typed handoff is useless,
especially for different row widths or large INSERT-only batches.
