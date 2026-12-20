# Uninstrumented ordered projection

Both accepted 32-commit replay pairs retained 128 locking catalog loads and returned the same 69,696 file entries. The guarded projection reduced catalog self CPU by 25.71% forward and 21.76% in reverse, and reduced publisher backend CPU by 15.54% and 9.13%. Elapsed time improved by 11.75% and 0.65%. The scratch witness reduced rows delivered by the statistics join from 16 to 8 for the key-only scan. The short replays ran with maintenance idle. Their variable elapsed effect is insufficient to predict capacity with compaction and readers. [Replay evidence](../../../docs/evidence/2026-12-20-managed-ordered-selective-stats.json)

This candidate reuses the measured transform over the pinned direct-default-v2 image. The child rebuilds only pg_lake_table with the guarded projection, while the engine, Iceberg library and authenticated managed worker stay pinned. The transform leaves the original snapshot, locking subquery, fallbacks and pruning logic in place, and removes the historical trace hook and all stage timers. The original prerequisite marker remains as the release baseline. A separate runtime marker records the rebuilt library and source identities. Only the experiment's authenticated publisher login receives the private option. The default branch retains the full loader.

## Local source check

From the repository, run the offline verifier with a clean pg_lake 8180647d4535 checkout. It checks deterministic output and equality with the accepted profile transformation after removing its tracing and timing code.

    PYTHONDONTWRITEBYTECODE=1 python3 experiments/wal_direct/managed_selective_stats/check_source.py \
      vendor/pg_lake

## Run after the current matrix

Use a signed bundle whose source revision matches the fixture checkout and keep it fixed across both arms. Use the original ordered-hour base and the fixture storage image IDs. Preflight both modes with --smoke. Run the timed arms sequentially from fresh volumes with exclusive access to the host. Reversing the order on fresh fixtures checks sensitivity to host and maintenance timing.

    set -e
    export LAKE_MANAGED_NATIVE_ARCHIVE=/path/to/signed/lake_replication-0.1.0-beta.5.tar.gz
    export PUSH_STORAGE_IMAGE='quay.io/minio/minio:RELEASE.2025-04-22T22-12-26Z@sha256:a1ea29fa28355559ef137d71fc570e508a214ec84ff8083e39bc5428980b015e'
    export PUSH_STORAGE_INIT_IMAGE='quay.io/minio/mc:RELEASE.2025-04-16T18-13-26Z@sha256:aead63c77f9db9107f1696fb08ecb0faeda23729cde94b0f663edf4fe09728e3'
    projection_base='lake-local-iceberg:direct-default-v2'
    test "$(docker image inspect --format '{{.Id}}' "$projection_base")" = 'sha256:3c8a35cb8af83a2c963b271d9711bac06c9352c556ef164b7a83bfd5796650de'
    docker build --pull=false --platform linux/arm64 --build-arg BASE_IMAGE="$projection_base" \
      -f experiments/wal_direct/managed_selective_stats/Dockerfile.runtime \
      -t lake-local-iceberg:ordered-selective-runtime-53a21f7 .
    export PUSH_PG_LAKE_IMAGE='lake-local-iceberg:ordered-selective-runtime-53a21f7'
    projection_id=$(docker image inspect --format '{{.Id}}' "$PUSH_PG_LAKE_IMAGE")
    python3 tests/local_iceberg/managed_ordered_selective_15m.py --image-id "$projection_id" --selection off
    python3 tests/local_iceberg/managed_ordered_selective_15m.py --image-id "$projection_id" --selection on

The intermediate fixture offers 7,200 mixed transactions at 8/s with PostgreSQL at one CPU and 512 MiB, and the engine at one CPU, 2 GiB cgroup cap, and 1,536 MB query memory. Swap is disabled. It retains 1,000 ms/32 commits/4,096 rows/8 MiB publication bounds and restores ordinary native maintenance at the original 20-second test cadence. The authenticated read-only session uses the patchset-v2 statement snapshot and samples consistent mirror reads every five seconds with a five-second statement timeout. Required outcomes are exact source-and-mirror rows, durable receipt and slot convergence within 90 seconds, bounded retries, maintenance completions on both tables, covered consistent reads, and no OOM kills. Compare sampled backlog, lag, progress through the final minutes, maintenance counts, retries and CPU. Compare completed-workload CPU only for pairs that both finish. Retain terminal failures and their frontier and reader evidence. If a drain miss returns a nonzero shell status, run the other arm separately after retaining the failed result.

A repeatable improvement with normal maintenance and consistent reads supports rerunning the unchanged ordered hour with the candidate. The 15-minute result cannot extend the qualified envelope. The original one-hour gate still uses 28,800 mixed commits at 8/s, the original caps, normal maintenance, the authenticated reader, and the same 90-second durable drain criteria. Explicit grouped selection and the packaged defaults stay unchanged.

Use the same verified runtime and signed archive for the private one-hour candidate. The one-hour option uses the original reader gate's transaction count and acceptance checks.

    python3 tests/local_iceberg/managed_ordered_selective_15m.py --image-id "$projection_id" --selection on --one-hour
