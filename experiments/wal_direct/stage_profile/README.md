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

See the [catalog CPU breakdown and matched compaction replay](catalog_cost.md) for the follow-up on the two offered-load profiling windows.

## Fixed-batch profiling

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

## Offered-load profile

Use the verified 3 GiB no-reader result as the baseline when available. If it
is unavailable, rebuild or recover the v17 runtime and source-pinned storage
images. An installed local qualification runtime with the pinned native
prerequisite is the base for the direct worker image, followed by prelock,
selective statistics and [statement snapshots](../read_snapshot/README.md).
The original native source guards must pass on a rebuild. Initialize the
pinned pg_lake submodule so provenance records its actual checkout revision.
Select the resulting tags with the three standard fixture environment variables.

```sh
docker build -f experiments/wal_direct/stage_profile/Dockerfile \
  --build-arg BASE_IMAGE="$PUSH_PG_LAKE_IMAGE" \
  -t lake-local-iceberg:wal-direct-late-stages .

# Start with a short unprofiled run if the original 3 GiB result is unavailable.
python3 tests/local_iceberg/wal_direct_late_job.py --fresh-control \
  --readers off --engine-memory-mib 3072 --smoke

# Use the fixture evidence path named in the control's status.json.
python3 tests/local_iceberg/wal_direct_late_job.py --baseline "$SMOKE_RESULT" \
  --profile-image lake-local-iceberg:wal-direct-late-stages \
  --readers off --engine-memory-mib 3072 --smoke

# Regenerate the full unprofiled baseline if needed.
python3 tests/local_iceberg/wal_direct_late_job.py --fresh-control \
  --readers off --engine-memory-mib 3072

python3 tests/local_iceberg/wal_direct_late_job.py --baseline "$FULL_RESULT" \
  --profile-image lake-local-iceberg:wal-direct-late-stages \
  --readers off --engine-memory-mib 3072
```

Run on a dedicated host with no competing fixtures. The controller writes
one fixture on fresh private volumes per invocation. A full run requires 3,600
seconds of offered writes plus the bounded drain and fixture overhead. It uses
8 source transactions/s, two one-core quotas, a 512 MiB PostgreSQL cap, a 3 GiB
engine cap, a 1536 MB engine query budget and no swap. Keep the v17 parent tag
selected by `PUSH_PG_LAKE_IMAGE`. The controller verifies the profile child's
parent layers and the baseline's executable input hashes and image identities.
A fresh baseline records new provenance as captured.

The offered-load mode logs from the persistent publishing backend on transaction
commit. Two short sampling windows centered near minutes 10 and 50 are
scheduled from the wrapper's installation. The analyzer translates the schedule
to workload elapsed time and records the first and last profile commit in each
window. The smoke uses abbreviated windows. In `profile-summary.json` catalog
CPU, wall time and file entries returned are divided by profiled source
transactions. The existing counter counts loader hash entries including repeated
loads. Executor scan effort and rows filtered within the executor require a
separate probe. The diagnostic also records window throughput, backlog, vacuum
elapsed time and sampled backend waits. These windows are descriptive even if
the complete fixture misses its drain deadline.
