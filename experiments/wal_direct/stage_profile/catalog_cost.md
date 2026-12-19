# Catalog cost per source transaction

Use the [offered-load profiler](README.md#offered-load-profile) to capture a raw results.json with both windows. Run this offline from the repository root.

~~~sh
python3 experiments/wal_direct/stage_profile/catalog_cost.py .qualification/PROFILE/results.json
python3 -m unittest discover -s tests/performance -p test_catalog_cost.py
~~~

The script reads only the supplied file. It keeps the outcome, error and SHA-256 in the output. It rejects incomplete publications and repeated LSNs. It weights each ratio by its denominator across a window. Multiply loads per source transaction by returned entries per load and CPU per entry to recover catalog CPU per transaction. The delta replaces early values with late values in that order. Individual contributions depend on order. The matched breakdown restricts each comparison to one source transaction count per publication.

## Diagnostic example

The [late catalog investigation](../../../docs/performance/wal-direct-late-catalog.md) used a rebuilt arm64 stack with readers off and a 3 GiB engine cap. Local profiled run lake-push-probe-20261219-110534-c53ec0ff used checkout e5bbadbca24abc5d3f31b17eec45df20418d5687 and pg_lake 8180647d4535fdb1ed223f92f301ba6094a8ec3e. Its results.json SHA-256 was 90728d6907a74c74f742eb643f1b8da172fb239b569bd0be79d69da4aff705dd. The run missed the 90-second drain with 28,711 of 28,800 transactions observed published. The windows cover only portions of this run.

| Quantity | Around minute 10 | Around minute 50 |
|---|---:|---:|
| Publications / source transactions | 38 / 981 | 30 / 940 |
| Catalog loads per transaction | 4.077 | 4.064 |
| Entries returned per load | 206.66 | 336.00 |
| Catalog CPU µs per returned entry | 15.69 | 18.45 |
| Catalog CPU ms per transaction | 13.22 | 25.20 |
| Native table lock self wall ms per transaction | 0.33 | 9.17 |
| Engine wait self wall ms per transaction | 34.97 | 39.57 |

All 68 publications followed the observed relation of four loads per source transaction plus two per publication. Increasing batch capacity alone would have little effect on that frequency if the mixed mutation pattern holds. The ordered CPU delta in ms per transaction was −0.04 from load frequency, +8.25 from entries per load and +3.77 from CPU per entry. At exactly 32 source transactions per publication, catalog CPU still rose from 14.28 to 27.61 ms per transaction, though the early subset had only four publications versus 23 late.

Hash entries include repeated output across calls. A join can return many SPI rows per entry. The counters cannot identify scanned tuples, blockers, or the cause of the eventual timeout. Table lock duration includes lock acquisition work. The profiler measures only the publication backend.

## Controlled next step

Use two disposable copies at the same aged frontier. Compact one before replaying the same short mixed trace. Keep maintenance settings, resource limits, batching and reader activity fixed. Swap the order on a repeat. Require identical source and mirror rows, progress and feedback safety. Compare entries per load and CPU per entry with lock time reported separately. Count compaction work when evaluating total cost. If fewer entries reduce catalog CPU, test a bounded file-count maintenance policy. If CPU per entry dominates, capture the loader SPI plan and rows filtered for the same snapshot and lock variant before changing the query.

## Run the fixed compaction comparison

Select the instrumented statement-snapshot image and pinned storage images from the [Wave 2 evidence](../../../docs/evidence/2026-12-19-native-wave2.json). Run the [fixture](../../../tests/local_iceberg/wal_direct_compaction_pair.py) sequentially with no competing tests. Each invocation prints its own evidence directory. Supply the four results.json paths in run order to the analyzer.

~~~sh
export WAL_DIRECT_PRELOCK=1 WAL_DIRECT_SELECTIVE_STATS=1 WAL_DIRECT_STATEMENT_SNAPSHOT=1
python3 tests/local_iceberg/wal_direct_compaction_pair.py
python3 tests/local_iceberg/wal_direct_compaction_pair.py --compact
python3 tests/local_iceberg/wal_direct_compaction_pair.py --compact
python3 tests/local_iceberg/wal_direct_compaction_pair.py
python3 experiments/wal_direct/stage_profile/compaction_pair.py "$control1" "$compact1" "$compact2" "$control2"
~~~

Each fresh arm builds four batches of 32 mixed transactions with target autovacuum disabled. The intervention runs VACUUM on both tables before two further batches of 32. Source equality and slot feedback are checked before and after intervention and at the end. One CPU per service, 512 MiB PostgreSQL and 2 GiB engine with swap disabled. The publishing backend timer excludes other processes. Worker time includes startup and publication. Replay cgroup CPU includes observers. Whole-fixture object request counts include growth, maintenance and verification. Comparisons exclude failed or repeated projects. Compare intervention plus replay time when judging payoff.

## Longer replay

Add `--replay-windows 6` to each invocation of the same fixture to follow costs through 192 source transactions. The analyzer checks matched runtime, resource caps, starting file metadata, batch count and intervention order. Each compacted record includes cumulative savings against its paired control at each 32-transaction boundary. Positive savings mean that cumulative worker time avoided exceeded the measured intervention cost. A later batch may reverse that result. Compare file counts, plans and workload before extrapolating to a trigger for maintenance.
