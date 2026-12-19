# Managed native M1 qualification on a4fc1d5

**M1 passed for the local experimental scope on 19 December 2026.** Grouped integration may begin in M2. Journaled publication remains the default. This decision excludes production readiness, sustained-load capacity, power loss, failover and automatic rebuild.

The candidate is [a4fc1d54e6b602fe1eb779dd72bf7c3751a4d0be](https://github.com/proddata/lake_replication/commit/a4fc1d54e6b602fe1eb779dd72bf7c3751a4d0be). Git verified its SSH signature before the builds. Both archives contained this exact revision in `SOURCE_REVISION`. The [run summary](../evidence/2026-12-19-native-m1-a4fc1d5.json) records the archive, binary, library, image and raw result digests. Evidence is local only.

## Installed acceptance

| Run | Verified behavior |
| --- | --- |
| Native lifecycle | Automatic snapshot and CDC, exact multiset equality after insert, update and delete, stop and resume, killed worker replacement, durable feedback, DROP and continued journal publication. |
| Safety | Publication with the old generation failed after stop and again after resume. The native login could read neither generic credentials nor another subscription’s scoped credentials. A journal subscription could not claim the native target. |
| Missing slot | Dropping the inactive slot caused one attempted start. The durable service error blocked further launches and the slot remained absent. |
| Invalidated slot | PostgreSQL invalidated the inactive slot at checkpoint with `idle_timeout`. The same fence held and the invalidated slot remained available for diagnosis until DROP. |
| Default package | Four journal executables, no native preparation function, rejected ambiguous beta.4 ownership with rollback, successful beta.5 backfill after disambiguation and exact journal mirrors. |

Both slot-loss runs checked `resync_required`, critical health, cleared supervisor PID and retry time, stale admission rejection, stable launcher start counts over three polling intervals before and after a PostgreSQL restart, unchanged stream records and exact mirror rows. DISABLE followed by ENABLE could not bypass the rebuild requirement. DROP removed the slot, registration, target identities, scoped schema and service status while preserving published rows. In all four native runs, confirmed flush equaled the durable replay floor and published LSN at the sampled feedback check.

## Reproduction and limits

Use a clean checkout of the candidate and the recorded Linux ARM64 images. The local runtime used PostgreSQL 18.6, one primary and database, the local pg_lake catalog, pgduck with a 1 GB memory limit and MinIO. The logical regression has its own source and destination and builds its pinned storage fixtures. The repository patch hash identifies the declared prerequisite. Runtime identity comes from the image and installed library hashes.

1. Run `git verify-commit HEAD`, `make check` and `cargo test --workspace --all-features --locked`. The repository checks passed and the all-features suite passed 86 tests with two ignored.
2. Run `INCLUDE_NATIVE_DIRECT=1 deploy/install/build-bundle.sh /private/tmp/lake-m1-native-a4fc1d5` and repeat with `INCLUDE_NATIVE_DIRECT=0` and output directory `/private/tmp/lake-m1-default-a4fc1d5`. Check the archive digests and revision before installation.
3. Set the three `PUSH_*` image variables from the summary and point `LAKE_MANAGED_NATIVE_ARCHIVE` to the native tarball. From the repository root run the following fixtures in separate disposable projects.

~~~sh
python3 tests/local_iceberg/managed_native_slot_loss.py missing
python3 tests/local_iceberg/managed_native_slot_loss.py invalidated
python3 tests/local_iceberg/managed_native.py
~~~

4. Run the [safety harness](../../tests/local_iceberg/managed_native_safety.py) with the same archive. Switch the archive variable to the default package for the [journal upgrade harness](../../tests/local_iceberg/managed_default_upgrade.py). The two classes were run from temporary drivers. Their Python syntax trees match the classes retained here. Use the harnesses from this report’s revision with the candidate packages.
5. For local recovery and the seven direct targets, overlay the default and native archives respectively on the local runtime in the summary. For the remote logical target, use the default archive on the separate logical base and set `LOCAL_LOGICAL_SOURCE_IMAGE` to the recorded source. In each derived image run the archive installer as root, install the uninstaller at `/qualification/uninstall.sh` and compare installed executables, extension library and SQL with the payload using `cmp`. The initial image build failed because the local base lacked the uninstaller directory. Creating that directory fixed the fixture. The local base already contained experimental binaries, so package membership was checked directly in the tarballs.
6. Set `PUSH_PG_LAKE_IMAGE` to each corresponding derived image and run the following Make targets individually. The seven direct fixtures use the experimental worker with their own control SQL. The installed acceptance fixtures above exercise packaged management.

| Make target | Recorded checks | Outcome |
| --- | ---: | --- |
| `local-iceberg-logical-regression-test` | 54 | Passed |
| `local-iceberg-recovery-test` | 15 | Passed |
| `local-iceberg-wal-direct-test` | 52 | Passed |
| `local-iceberg-wal-direct-coalescing-test` | 52 | Passed |
| `local-iceberg-wal-direct-snapshot-test` | 30 | Passed |
| `local-iceberg-wal-direct-streaming-test` | 49 | Passed |
| `local-iceberg-wal-direct-contract-test` | 15 initial, 66 rerun | Failed initial exit assertion, passed with corrected fixture |
| `local-iceberg-wal-direct-outages-test` | 27 | Passed |
| `local-iceberg-wal-direct-retry-test` | 53 | Passed |

## Crash fixture investigation

The original contract run failed on its expectation that losing a successful COMMIT reply terminates the worker with an error. The server log confirmed the backend crash. The worker logged a publication disconnect and reconnected. The [worker](../../worker/src/direct.rs) reads the durable commit count on reconnect and sends feedback at the recovered publication when its one-commit budget is complete. An independent run of `python3 tests/local_iceberg/direct_lost_reply.py` dropped a successful COMMIT completion through a proxy. It verified one durable publication, exact rows, feedback at the replay floor and no duplicate after restart.

The [corrected contract fixture](../../tests/local_iceberg/direct_contract_recovery.py) was the only changed file during the rerun. It required a reconnect after the backend crash, exactly one durable source commit and publication, matching row fingerprints, safe feedback through the recovered LSN and exactly-once continuation. The precommit crash still required worker failure, no feedback advance and full rollback. All 66 checks passed on the same native image. The outage run separately verified WAL removal, refusal to proceed, preserved progress and an explicit fresh snapshot. Managed slot invalidation used idle timeout. All projects cleaned up successfully.
