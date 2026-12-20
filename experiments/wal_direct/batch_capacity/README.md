# A2 private ordinary direct batch capacity experiment

This [asynchronous publication investigation](../../../docs/roadmap/async-publication.md) checks whether an existing backlog can be published with a higher transaction ceiling at a fixed 60-second window. The worker defaults to 32 and permits up to 128 only in the experimental image. The probe replaces the matching publish function only in the disposable database. Both source edits fail closed on hash drift. The 4,096-row and 8 MiB limits, feedback rules, interval maximum and streamed path are unchanged.

Use a checkout with the pinned vendor source. From the repository root, export PUSH_PG_LAKE_IMAGE for the existing [direct lab runtime](../README.md) plus its pinned PUSH_STORAGE_IMAGE and PUSH_STORAGE_INIT_IMAGE. Retain the base image ID and run the journal regressions on the selected runtime.

~~~sh
python3 -m unittest discover -s tests/performance -p test_batch_capacity.py
docker image inspect --format '{{.Id}}' "$PUSH_PG_LAKE_IMAGE"
docker build --build-arg BASE_IMAGE="$PUSH_PG_LAKE_IMAGE" -f experiments/wal_direct/batch_capacity/Dockerfile -t lake-local-iceberg:batch128 .
PUSH_PG_LAKE_IMAGE=lake-local-iceberg:batch128 python3 experiments/wal_direct/batch_capacity/check.py
PUSH_PG_LAKE_IMAGE=lake-local-iceberg:batch128 make local-iceberg-wal-direct-coalescing-test local-iceberg-recovery-test
~~~

For 129 complete two-table commits, expect five publications at the default and two with an explicit 128 cap. Reject 129 as a configured cap in both layers. Exit after committing a group of 128 before sending feedback, then resume with reduced row and byte limits. Require exact mirrors, expected checkpoint counters and bounded slot feedback. The result records the worker binary and SQL hashes alongside fixture provenance.

The batches are preloaded and the worker exits after a fixed number of source transactions. This is a correctness check only. Measure arrival rate, resource usage, latency and actual batch sizes separately on matched aged mirrors. A 128-commit batch at eight commits per second fills in roughly 16 seconds before any other limit. Longer windows still require bounded processing of larger groups.
