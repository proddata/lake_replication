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

## Same-image repetitions and reader soak

Use the uninstrumented v16 image for **both** controls and candidates. The
repeat runner sets `lake_direct.selective_stats` explicitly off/on for new
publishing sessions, checks that setting before measurement, and rejects
changed image/native identities between cases. Coordinated locks, source data,
CPU/RAM/no-swap limits and the 20-second native maintenance interval match.

```sh
python3 tests/local_iceberg/wal_direct_selective_repeat.py --phase smoke
python3 tests/local_iceberg/wal_direct_selective_repeat.py --phase pairs
```

Pairs use fresh volumes and 7,200 transactions at 8/second, in order off/on,
on/off, off/on. A control drain timeout is retained and the sequence continues;
unexpected failures stop it. All completed cases must have the same final row
hashes. Total completed-workload CPU is compared only when both cases finish.

The predeclared soak gate requires all three enabled cases to pass and at least
two pairs to favor enabled completion (control hits the drain timeout) or both
lower sampled p95 lag and lower maximum backlog. In completed pairs, enabled
total CPU must remain within 10% of control. This is a descriptive gate, not a
statistical significance or production-capacity test. The runner records the
decision as `soak_eligible` and explains its reason.

If that gate passes, run the one-hour candidate soak:

```sh
python3 tests/local_iceberg/wal_direct_selective_repeat.py --phase soak
```

It offers 28,800 source transactions at 8/second with the same native
maintenance. A persistent reader checks mirror row counts, ID sums and counts
of updated rows across both tables in one statement every five seconds after
the previous query. A five-second statement timeout bounds each read. Failed
or inconsistent reads fail the fixture. Exact full-row/source comparisons run
at the end. Reader CPU, storage requests and contention are part of this
workload; it must not be compared as if it were the no-reader paired test.
The smoke phase exercises this reader on 300 source transactions first.

On macOS, wrap each sequence with `/usr/bin/caffeinate -i` to prevent sleep
during measurement. Do not run competing qualification. Derive compact results
after the sequences finish with:

```sh
python3 experiments/wal_direct/selective_stats/summarize_repeat.py \
  /path/to/smoke/results.json /path/to/pairs/results.json \
  /path/to/soak/results.json --output /tmp/selective-repeat-summary.json
```

Omit the soak index if its gate did not pass. The summarizer rejects incomplete
sequences, changed pair/soak image/native identities or changed executable
harness hashes. Record the raw archive's location, availability and SHA-256
with `--archive-metadata archive.json`; keep full captures outside Git.
Terminal reader-soak failures are retained with their sequence error; an
unfinished sequence is rejected. Failed cases have no completed-workload CPU
comparison.
