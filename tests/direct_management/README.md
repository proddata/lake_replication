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
