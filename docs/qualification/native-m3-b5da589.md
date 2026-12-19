# Managed native admission and recovery on b5da589

On 19 December 2026 the first M3 increment passed nine installed fixtures on signed revision b5da58927164a165791af9f4ed11014b65bb62e2. The [evidence summary](../evidence/2026-12-19-native-m3-b5da589.json) identifies both archives, runtime images, installed worker hashes, pg_lake libraries, individual results and local retention. Each fixture used a fresh isolated Compose project. The scope is a single PostgreSQL 18.6 primary and database with a local Iceberg catalog. Native registration requires the opt-in bundle. Journaled remains the default.

## Installed results

| Fixture | Observed behavior |
| --- | --- |
| Pressure | A stopped slot crossed warning and critical WAL thresholds. A 15,000-byte value exceeded a 1 KiB CDC budget. The supervisor recorded a terminal error without advancing the mirror, receipt or feedback. The fence survived restart. Explicit disable, an increase to 8 MiB and enable published the retained transaction once. An obsolete generation could not fence the new one. |
| Admission | A subscription count limit rejected a competing create. With two stopped registrations and 1 MiB available, competing enables admitted one. Refusal preserved generation and feedback. Raising the ceiling permitted exact catch-up on both mirrors. Drop released both reservations. |
| Missing and invalidated slots | Removing the slot and separately invalidating it through the idle timeout produced critical status with explicit rebuild guidance. Polling and restart left the receipt unchanged with no replacement slot or repeated launches. |
| Grouped and ordered | The grouped worker exited after durable commit and before feedback. Replacement caught up with the original source count. The ordered fixture exercised the same mutation workload without failure injection. |
| Safety and ordinary lifecycle | Scoped access, stale publication fencing, exclusive target ownership, automatic snapshot, CDC, worker restart, stop, resume, cleanup and continued journal publication passed. |
| Default install and upgrade | Native preparation, resource limits and status view were absent. The journal upgrade rejected ambiguous ownership, preserved the existing owner and produced exact rows. |

## Reproduction and limits

Build with deploy/install/build-bundle.sh in separate output directories using INCLUDE_NATIVE_DIRECT=1 and 0. Use the pinned images in the summary and set LAKE_MANAGED_NATIVE_ARCHIVE to the native tarball for the first eight probes and the default tarball for the last. Run from the clean signed checkout.

~~~sh
cd tests/local_iceberg
python3 managed_native_pressure.py
python3 managed_native_budget.py
python3 managed_native_slot_loss.py missing
python3 managed_native_slot_loss.py invalidated
LAKE_NATIVE_TEST_STRATEGY=grouped LAKE_NATIVE_TEST_FEEDBACK_CRASH=1 python3 managed_grouped.py
LAKE_NATIVE_TEST_STRATEGY=ordered python3 managed_grouped.py
python3 managed_native_safety.py
python3 managed_native.py
LAKE_MANAGED_NATIVE_ARCHIVE="$DEFAULT_ARCHIVE" python3 managed_default_upgrade.py
~~~

During development make check caught obsolete direct worker hashes in the experimental 128-commit overlay. Refreshing the input and transformed digests restored the check. The overlay guard still requires the sole transformation to be the transaction ceiling. The Rust all-feature suite and formatting checks passed. Preliminary installed runs used a development bundle and are excluded from the signed results.

[Resource controls](../guides/native-pressure.md) reserve logical CDC buffer capacity. RSS is sampled and WAL thresholds alert operators. Neither bounds physical memory or disk usage. Managed streaming remains disabled. N10 stays open for aggregate WAL, copy and spill budgets, outage recovery, contention under large concurrent transactions, explicit rebuild and application headroom. The separate one-hour reader test and release qualification remain open.
