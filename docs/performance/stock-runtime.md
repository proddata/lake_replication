# Stock and ordered projection runtimes under short mixed load

Both local images drained 120 source commits in every run, with exact final
rows on two mirrors and slot feedback caught up. The faster runtime changed
between pairs. These short runs give no clear throughput winner.

| Run order | PostgreSQL | Commits/s including drain | Drain after writes (s) | PostgreSQL + pgduck CPU (s) | Publications | PUTs |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Stock | 18.7 | 6.80 | 2.65 | 10.38 | 6 | 1,062 |
| Projection | 18.6 | 6.64 | 3.06 | 10.66 | 7 | 1,072 |
| Projection | 18.6 | 7.16 | 1.76 | 8.59 | 8 | 1,068 |
| Stock | 18.7 | 6.93 | 2.31 | 9.20 | 8 | 1,088 |

The [fixture](../../tests/local_iceberg/managed_runtime_benchmark.py)
uses the [installed ordered workload](managed-grouped-baseline.md).
Each source transaction inserted four rows per heap and, after the first,
updated and deleted one prior row per heap. The requested interval was
125 ms, with 256-byte text values. One warmup commit preceded measurement.
Native maintenance ran on both tables with a five-second naptime. Each
service had one CPU of quota. PostgreSQL had 512 MiB and pgduck 2 GiB,
with swap disabled. No OOM kills or native deadlock retries were recorded.
CPU includes the observers and excludes storage and host processes.

These measurements compare complete images. PostgreSQL minor versions,
runtime patches, batch grouping and maintenance timing differ. The
observer samples and the short drain window affect the result. This
workload establishes neither peak capacity nor a sustained drain rate.

## Reproduce

Use the [stock fixture storage variables](../qualification/stock-pg-lake.md#repeat-the-local-test)
and the [typed development archive and image identities](../qualification/m4-development.md#typed-additions-and-streamed-replay).
The Linux ARM64 images used pg_lake `8180647d4535fdb1ed223f92f301ba6094a8ec3e`.
The projection arm verified the runtime manifest and enabled the worker's
selective statistics setting. Run each command separately on fresh projects
and repeat in reverse order. Supply the digest of the archive being tested.

```sh
digest=c4193a77bda42088cc3224947fa155e27ddd97391d6b3c4457de4bf8a0874544
PUSH_PG_LAKE_IMAGE=lake-replication-poc:8180647-pg18 \
  python3 tests/local_iceberg/managed_runtime_benchmark.py stock --archive-sha256 "$digest"
PUSH_PG_LAKE_IMAGE=lake-local-iceberg:pilot-fixture-36a4e99 \
  python3 tests/local_iceberg/managed_runtime_benchmark.py projection --archive-sha256 "$digest"
```

All four projects cleaned up successfully. Results are local under `.qualification/`.

| Project | results.json SHA-256 |
| --- | --- |
| `lake-push-probe-20261231-151058-0f37568a` | `9d65d2f4bac0f431a8389dc0527e90dd7d5051b4714cc39185912096c529c18b` |
| `lake-push-probe-20261231-151150-81852901` | `022e58b5ce02874e3bb30043ff41ba210451002d774a4af0f941892a40d56098` |
| `lake-push-probe-20261231-151334-1f66b1e3` | `d8e6c8945c7e8c79670d54fb8736e50c8c4ecea6f689cbfcdb292b984a62da88` |
| `lake-push-probe-20261231-151430-65a980f6` | `6109bf7a1d86317d2ca8e77a27997e72599398f09c24c62f9fd3cdb1744550c8` |
