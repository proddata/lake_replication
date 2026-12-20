# Managed ordered mutation statistics projection

This private experiment reuses the earlier statistics projection on the measured 0d7f139 replay child of patchset v2. It limits the projection to internal Iceberg result scans whose only referenced variable is the local bigint attribute named id in position 1. Other shapes use the original full loader. The original snapshot choice, partition metadata, all-file FOR UPDATE subquery, outer statistics join, downstream pruning, statement order and receipt code remain in place. The held locks and exact rows are checked by the replay and scratch-table fixture. The projection reduces rows returned by the statistics join, while each ordered operation still loads the current catalog.

The harness ages both arms with the option off. In the final fixed 32-commit publication, its authenticated wrapper sets the custom parameter transaction-locally to off or on. The same child image and same managed binary run both arms. The final batch's locking loader uses the original 0d7f139 stage IDs, so the comparison can distinguish catalog CPU from broader wall time. The scratch check runs after the measured batch and tests locked unrelated file rows, the class-101 target lock, rollback, own writes in ordered statements, unsupported filter fallback and missing key statistics. Use fixed-batch CPU as the performance outcome. A lower SPI row count demonstrates the intended mechanism, while a stage CPU reduction remains an empirical question.

## Offline source validation

Run the following from the private worktree. It reconstructs the pinned measured source in a temporary directory, verifies that two independent transformations produce identical output, and verifies key SQL/snapshot/locking invariants. It has no Docker dependency.

    PYTHONDONTWRITEBYTECODE=1 python3 experiments/wal_direct/managed_selective_stats/check_source.py \
      /Users/georg/Developer/prodddata/lake_replication/vendor/pg_lake

## Build and replay

Use the ARM64 Docker context and the locally cached instrumented replay child from source 0d7f139. The archive is the signed 53a21f7 release archive. Run in the existing private worktree when restarting Docker experiments.

    cd /private/tmp/lake-direct-schema-53a21f7
    set -e
    export LAKE_MANAGED_NATIVE_ARCHIVE=/private/tmp/lake-direct-default-53a21f7/lake_replication-0.1.0-beta.5.tar.gz
    export PUSH_STORAGE_IMAGE='quay.io/minio/minio:RELEASE.2025-04-22T22-12-26Z@sha256:a1ea29fa28355559ef137d71fc570e508a214ec84ff8083e39bc5428980b015e'
    export PUSH_STORAGE_INIT_IMAGE='quay.io/minio/mc:RELEASE.2025-04-16T18-13-26Z@sha256:aead63c77f9db9107f1696fb08ecb0faeda23729cde94b0f663edf4fe09728e3'
    projection_base='lake-local-iceberg:ordered-replay-53a21f7'
    test "$(docker image inspect --format '{{.Id}}' "$projection_base")" = 'sha256:469623f3b97d76ca11677849d0d2e971c7da69605169696d71155dc8de83ee9b'
    docker build --pull=false --platform linux/arm64 --build-arg BASE_IMAGE="$projection_base" \
      -f experiments/wal_direct/managed_selective_stats/Dockerfile \
      -t lake-local-iceberg:managed-ordered-selective-53a21f7 .
    export PUSH_PG_LAKE_IMAGE='lake-local-iceberg:managed-ordered-selective-53a21f7'
    projection_image=$(docker image inspect --format '{{.Id}}' "$PUSH_PG_LAKE_IMAGE")
    python3 tests/local_iceberg/managed_ordered_selective_stats.py --image-id "$projection_image" --selection off
    python3 tests/local_iceberg/managed_ordered_selective_stats.py --image-id "$projection_image" --selection on
    python3 experiments/wal_direct/managed_selective_stats/compare_selection.py OFF_RESULTS ON_RESULTS

Repeat the matched pair in reverse order. A same-image counters-off pair measures publishing-backend overhead with the stage timers disabled. The dependency marker verifies the exact measured engine and table libraries before applying the overlay, then records the transformed source and rebuilt table-library hashes. The previous patchset marker still describes the released prerequisite. This image is private, retains the diagnostic clocks, and is intended for the controlled replay. If this test passes, the original one-hour ordered gate with the reader and normal maintenance is still the capacity check for any future candidate. The packaged strategy selection and release evidence stay in place.
