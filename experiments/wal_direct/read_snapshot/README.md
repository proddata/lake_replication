# Native statement snapshot experiment

The original concurrent-reader soak fails on selective v16 after about 25
minutes. A small native-only reproducer also observes a split read with
selective statistics disabled, and on the coordinated v14 baseline: one SQL
statement can read different committed epochs from two tables updated in one
transaction. Ordinary heap controls and quiescent source/mirror comparisons
remain consistent. A repeatable-read control completes without a split read.

The pinned native `CreatePgLakeScanSnapshot` obtains a transaction snapshot
while preparing each scan. At READ COMMITTED, reacquiring snapshots during
scan preparation can move beyond the caller's statement snapshot. This child
tests using `GetActiveSnapshot()` for read-only scans instead. Result-relation
mutation scans retain the original fresh-snapshot behavior, which also
supports native locking and visibility of preceding writes.

This is an **opt-in private experiment**. It does not modify the vendor
checkout, release prerequisites or installed subscription APIs. Source/library
hash guards require the selective v16 parent. The inherited selector marker
describes the previous layer; the new
`/usr/share/pg_lake/lake-direct-read-snapshot.json` records the superseding
snapshot source and library hashes. The test parameter is
`lake_direct.statement_snapshot='on'`; absent/off retains the old path.

```sh
docker build -f experiments/wal_direct/read_snapshot/Dockerfile \
  -t lake-local-iceberg:wal-direct-read-snapshot-v17 .
export PUSH_PG_LAKE_IMAGE=lake-local-iceberg:wal-direct-read-snapshot-v17
# Select the pinned storage images from the selective-statistics instructions.
export WAL_DIRECT_PRELOCK=1
python3 tests/local_iceberg/wal_direct_reader_snapshot.py \
  --statement-snapshot --require-consistent --iterations 2000
```

The diagnostic alternates the original Boolean soak query and a detailed JSON
variant, preserving both query plans and the first mismatch. A native writer
updates two mirrors and two heap controls in one transaction, without a WAL
publisher. Its `reader_invariant_passed` field is the reader outcome; a
diagnostic fixture can otherwise finish successfully while reproducing the
known bad control. Use `--require-consistent` for a positive qualification.
`--query original` tests only the exact soak query. Repeatable-read control:

```sh
python3 tests/local_iceberg/wal_direct_reader_snapshot.py \
  --isolation 'repeatable read' --require-consistent --iterations 2000
```

For the N7 diagnostic, use the same pinned image and storage environment.
Run these sequentially on an idle host.

~~~sh
python3 tests/local_iceberg/wal_direct_reader_snapshot.py --query matrix --iterations 2000 --statement-snapshot --require-consistent
python3 tests/local_iceberg/wal_direct_reader_snapshot.py --query matrix --iterations 2000 --isolation 'repeatable read' --require-consistent
~~~

The matrix rotates a join on the stable payload and two scalar subqueries,
each issued directly and via a prepared statement. Use `--query join`,
`--query subquery`, `--query prepared_join` or `--query prepared_subquery`
to isolate a case. Each statement must return exactly one matching pair of
epochs. The separate heap and mirror statements can see different epochs at
READ COMMITTED. The fixture records the two plans per shape, first skew,
read counts and epoch range. Positive runs require progress for each shape.
The final check reuses the reader session and its prepared statements after
the writer stops. This fixture excludes concurrent maintenance and schema
changes. Those N7 checks and journal crash regressions remain separate.

For existing direct fixtures, `WAL_DIRECT_STATEMENT_SNAPSHOT=1` checks the image
marker and enables the private parameter for new sessions. Run type/full-row
identity/lifecycle journal checks with
`wal_direct_read_snapshot_journal.py --case types|full|lifecycle`, plus direct
mutation, coalescing, streaming, snapshot, retry, lock and real-crash checks.
The journal wrapper enables both private native experiments.

Only after those checks, repeat the one-hour reader soak using the v17 image
and both opt-ins:

```sh
export WAL_DIRECT_SELECTIVE_STATS=1 WAL_DIRECT_STATEMENT_SNAPSHOT=1
/usr/bin/caffeinate -i python3 tests/local_iceberg/wal_direct_selective_repeat.py \
  --phase soak
```

Preserve the failed v16 soak and distinguish the corrected native runtime from
the original off/on performance pairs. A corrected soak is a new qualification
of stability/read visibility, not a repeated CPU comparison. See the
[qualification report](../../../docs/performance/wal-direct-selective-repeat.md).

The corrected run completes 723 consistent reads but misses its 90-second
drain deadline after the one-hour write phase. It is not a passing load
qualification and does not reach final source/mirror row verification. Keep
that outcome distinct from targeted reader and recovery correctness.

`summarize.py manifest.json --output summary.json` combines the original
smoke/pairs/failed-soak indexes, labeled reader diagnostics, regression results
and a separate `fixed_soak_index`. It preserves terminal failures, rejects
changed identities within each runtime group, and checks actual library
hashes where the diagnostic records them. Full plans and sources remain in
the raw archive; the compact record includes result digests and explicit
`reader_invariant_passed` outcomes for known bad controls.
