# Inspect the locked metadata loader

At pg_lake revision 8180647d4535fdb1ed223f92f301ba6094a8ec3e the [file loader](../../../vendor/pg_lake/pg_lake_table/src/fdw/data_files_catalog.c) locks all matching data-file rows in a subquery, then joins partition values and column statistics. The [private selective projection](../selective_stats/patch.py) narrows the inner statistics join using an array parameter. It preserves the file-row lock set. The same SPI result can contain many rows per file. Neither returned hash entries nor SPI rows measure scan volume.

Run on a disposable mirror with the [Wave 2](../../../docs/evidence/2026-12-19-native-wave2.json) wave1-read_snapshot image and pinned storage image variables from the regular direct fixtures. The fixture requires a checkout with the pinned submodule initialized. It uses a private superuser and synthetic data. Run separately from timed benchmarks.

~~~sh
export PUSH_PG_LAKE_IMAGE=lake-local-iceberg:wave1-read_snapshot
export WAL_DIRECT_PRELOCK=1 WAL_DIRECT_SELECTIVE_STATS=1 WAL_DIRECT_STATEMENT_SNAPSHOT=1
python3 experiments/wal_direct/loader_probe/check.py --windows 4
python3 -m unittest discover -s tests/performance -p test_loader_probe.py
~~~

Read samples in the resulting local results.json. Three attempts at automatic nested EXPLAIN logging yielded no matching plans. This diagnostic instead uses [reconstructed SQL](loader.sql) from the pinned native source with the data-only filter and FOR UPDATE. In a new private superuser backend, acquire the native target lock and run EXPLAIN ANALYZE with buffers on a prepared statement. Roll back after the statement. Use fresh sessions and reverse the order of full and selective statistics between the first and last growth samples. The selection uses the id column's field ID. Compare ten batches with and without a vacuum following batch four.

~~~sh
python3 experiments/wal_direct/loader_probe/check.py --windows 10
python3 experiments/wal_direct/loader_probe/check.py --windows 10 --compact-after 4
~~~

The fixture checks exact final rows, committed transaction count and feedback bounds. It cannot reproduce in-process SPI plan reuse, extension-owner permissions, snapshot selection or the publisher transaction. Rolled-back probes can warm caches. Do not interpret this as an execution time benchmark.

Inspect files and data_file_column_stats scan output, filters, joins and buffer counts alongside root output. Per-loop row averages multiplied by loops may round. Buffer counts include children. Preserve both outer joins, the native snapshot and the complete file lock set in any subsequent intervention.
