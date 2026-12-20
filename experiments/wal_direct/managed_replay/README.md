# Fixed-batch managed ordered diagnostic

This diagnostic uses the exact Linux ARM64 archive and base image from the [ordered one-hour gate](../../../docs/qualification/native-direct-default-53a21f7.md#ordered-one-hour-gate). It applies a private timing overlay and keeps the installed managed worker. Each fresh fixture ages both mirrors with fixed 32-commit ordered publications, then measures an identical 32-commit mixed batch. One arm runs with maintenance idle. The overlap arm starts VACUUM on one target and requires a sampled publisher wait on that backend's class-101 lock. The final checks compare exact rows, durable receipts, and slot feedback.

Use a disposable checkout of signed 53a21f7 with the pinned vendor revision. Copy this directory and tests/local_iceberg/managed_ordered_replay.py into that checkout. The fixture records and hashes its diagnostic files separately from the installed archive. Use the pinned storage images and the ordered-hour base recorded in the [evidence](../../../docs/evidence/2026-12-20-native-direct-default-53a21f7.json). Set LAKE_MANAGED_NATIVE_ARCHIVE to the archived tarball.

~~~sh
base=lake-local-iceberg:direct-default-v2
test "$(docker image inspect --format '{{.Id}}' "$base")" =   'sha256:3c8a35cb8af83a2c963b271d9711bac06c9352c556ef164b7a83bfd5796650de'
docker build --pull=false --platform linux/arm64 --build-arg BASE_IMAGE="$base"   -f experiments/wal_direct/managed_replay/Dockerfile -t lake-local-iceberg:ordered-replay-53a21f7 .
export PUSH_PG_LAKE_IMAGE=lake-local-iceberg:ordered-replay-53a21f7
image=$(docker image inspect --format '{{.Id}}' "$PUSH_PG_LAKE_IMAGE")
python3 tests/local_iceberg/managed_ordered_replay.py --image-id "$image" --aged-batches 1 --arm idle
python3 tests/local_iceberg/managed_ordered_replay.py --image-id "$image" --aged-batches 8 --arm idle
python3 tests/local_iceberg/managed_ordered_replay.py --image-id "$image" --aged-batches 8 --arm overlap
python3 tests/local_iceberg/managed_ordered_replay.py --image-id "$image" --aged-batches 8 --arm idle --counters-off
python3 experiments/wal_direct/managed_replay/compare.py IDLE_RESULTS OVERLAP_RESULTS
~~~

Repeat the measured arms in reverse order. Preserve any arm that misses its required overlap or fails to sample the blocking backend. The comparison tool checks the starting file witness, runtime, publication bounds and resource limits. The native lock clocks include scheduler delay, so use sampled blockers for attribution. Returned catalog entries describe loader output, and the metric does not count all rows examined by SPI. Manual compaction can reduce later catalog work during the measured batch. These short replays leave the one-hour capacity and reader criteria unchanged.
