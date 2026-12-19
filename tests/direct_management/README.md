# Isolated direct lifecycle tests

The [N4 ownership model](ownership.sql) checks constraints in one transaction. The [N9 concurrency fixture](lifecycle.py) creates private [control tables and functions](lifecycle.sql) in a disposable PostgreSQL 18 cluster. Use a fresh container. This fixture leaves two login roles and a schema in the container until removal.

~~~sh
set -eu
container=$(docker run --rm -d --network none -e POSTGRES_HOST_AUTH_METHOD=trust postgres:18.7-bookworm)
trap 'docker stop "$container" >/dev/null' EXIT
for attempt in $(seq 1 60); do
    docker exec "$container" pg_isready -h 127.0.0.1 -U postgres >/dev/null && break
    sleep 1
done
docker exec -i "$container" psql -X -v ON_ERROR_STOP=1 -U postgres < tests/direct_management/ownership.sql
python3 tests/direct_management/lifecycle.py "$container"
~~~

The harness observes the blocker PID before releasing an in-flight publication. Independent non-superuser sessions exercise service and launch locking in [the existing order](../../migrations/0028_initial_copy_leases.sql). The fixture assumes a trusted worker domain. Generation checks reject stale requests but do not authenticate a supervisor lease. A heap effect ledger models a transactional write. Actual Iceberg commits, replay authorization, slot retention, worker launch, credential rotation, upgrades and drop cleanup remain untested. No fixture object is installed by the extension.

## Native stop and restart fixture

Run python3 tests/local_iceberg/direct_native_lifecycle.py with the pinned local Iceberg runtime and storage images. The fixture installs native.sql after the ordinary direct bootstrap. It blocks a real publisher on the stream row, proves the stop session waits on the generation lock, then releases publication and checks that stop preserves the committed progress. A stopped generation and a stale generation cannot write the retained transaction. The next generation publishes it and catches up on feedback.

The fixture also installs worker_grants.sql. The worker uses separate non-superuser source and sink logins. The sink generation is bound to its authenticated login through a table owned by the controller. The privileged publication wrapper checks the login before acquiring the generation lock. Denial checks cover direct writes, unfenced apply, lifecycle transitions and an unbound login supplying a forged session setting.

This is a single-stream fixture. The wrapper owner is the prototype superuser. The sink can read the control columns needed by the existing worker, including the control-system functions granted in the fixture. Per-subscription lookup APIs, dedicated function ownership and controller-managed sender reaping remain open.

## Two native streams in one database

Run python3 tests/local_iceberg/direct_scoped.py on a local Iceberg image built with the current experimental worker. The fixture provisions two empty mirrors, two slots and two control schemas. Each stream has its own generation logins, progress and advisory lock. An administrator reserves each target and slot in the fixture registry. Workers select the control schema through LAKE_DIRECT_CONTROL_SCHEMA. Database grants enforce access to that schema. The test controller fences one stream, disables its old sink and source logins, waits for the exact slot sender and worker to exit, then restores source admission and starts the new generation. The second stream can publish while the first is stopped.

The controller is fixture code. The packaged supervisor has no direct launch entry. The test assumes an isolated trusted administrator, pre-provisioned empty tables and ordinary WAL. Source REPLICATION roles are database credentials with PostgreSQL-wide replication capabilities. A scoped sink login remains necessary even with per-stream schemas. Automatic restart after sink failure, shared subscription metadata, credential provisioning, and snapshot bootstrap remain open.

## Controller drop fixture

Run `python3 tests/direct_management/drop_check.py` with the same pinned images as the two-stream fixture. It verifies that the controller rejects drop while a stream is running and rejects a stale generation after stop. The stopped stream's login cannot publish. The controller removes the inactive slot and its control schema, releases the target claim, and verifies exact mirror contents before and after the other stream publishes another transaction.

The test owns both slots and control schemas. Slot removal can take effect independently of SQL rollback, so the controller keeps the claim until control cleanup commits and accepts a missing slot during a cleanup retry. Worker roles remain in the disposable database. Packaged subscription drop and recovery after interrupted cleanup require separate qualification.
