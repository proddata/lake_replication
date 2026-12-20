#!/usr/bin/env python3
"""Integration coverage for the unified lake_replication PostgreSQL extension
inside the running lab's PostgreSQL container, then proves that
`CREATE SUBSCRIPTION ... WITH (lake_target = 'iceberg', lake_publication_mode = 'journaled')`,
`ALTER SUBSCRIPTION ... DISABLE`, and `DROP SUBSCRIPTION` are all
intercepted and routed to this project's own lake_replication.* control
plane -- with real source-identity discovery via dblink, not a stub --
instead of PostgreSQL's real subscription/slot/apply-worker machinery ever
running. Also installs and checks the crunchy_iceberg-shaped monitoring
views. See docs/archive/investigations/native-subscription-spike.md for the historical design work.

The second half of this probe goes further: it builds the four Rust worker
binaries, copies them into the lab container, and proves that a single
`CREATE SUBSCRIPTION` genuinely starts replication end to end (initial copy
of pre-existing rows, then live INSERT/UPDATE streaming into a real Iceberg
table) with no separate manual step, and that `DROP SUBSCRIPTION` stops the
supervisor process cleanly without crashing the cluster -- the fix for a
real crash this probe caught during development, where SIGTERM-ing a
detached worker in this container (PostgreSQL runs as PID 1 here) made the
postmaster treat it as a crash and restart the whole cluster.

This exercises the shipped replication path. Requires the lab's PostgreSQL
image (it ships pg_config/gcc/make and the matching server headers to
compile a PGXS extension in place; see the Dockerfile), and either a Linux
host or a working `docker run rust:bookworm` fallback to cross-build the
worker binaries for the container's architecture.
"""
import json
from datetime import datetime, timezone
from pathlib import Path
import subprocess
import sys
import time


ROOT = Path(__file__).resolve().parents[2]
EXT_DIR = ROOT / "extensions" / "lake_replication"
COMPOSE = ["docker", "compose", "-p", "lake-replication-lab",
           "-f", str(ROOT / "deploy/docker-compose/compose.yml")]
RUN = datetime.now(timezone.utc).strftime("subsug_%Y%m%d_%H%M%S")
RESULTS = ROOT / ".lab" / RUN
EVIDENCE = {"run": RUN, "checks": []}
TABLE = RUN
PUBLICATION = f"{RUN}_pub"
SUBSCRIPTION = f"{RUN}_sub"
WORKER_BIN_DIR = "/usr/local/bin"
WORKER_BINARIES = ["lake-replication-receiver", "lake-replication-publisher",
                   "lake-replication-initial-sync", "lake-replication-supervisor"]


def command(args, timeout=60, **kwargs):
    return subprocess.run(args, text=True, capture_output=True, timeout=timeout, **kwargs)


def sql(database, statement, *, check_result=True):
    result = command(COMPOSE + ["exec", "-T", "postgres", "psql", "-XAt",
                     "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", database],
                     input=statement)
    if check_result and result.returncode:
        raise RuntimeError(result.stderr.strip())
    return result


def value(database, statement):
    return sql(database, statement).stdout.strip()


def check(name, actual, expected):
    passed = actual == expected
    EVIDENCE["checks"].append({"name": name, "passed": passed,
                               "actual": actual, "expected": expected})
    print(f"{'PASS' if passed else 'FAIL'} {name}", flush=True)
    if not passed:
        raise AssertionError(f"{name}: expected {expected!r}, got {actual!r}")


def container_id():
    result = command(COMPOSE + ["ps", "-q", "postgres"])
    if result.returncode or not result.stdout.strip():
        raise RuntimeError("lab postgres container is not running (run `make lab-up` first)")
    return result.stdout.strip()


def build_and_install_extension(cid):
    remote_root = f"/tmp/{RUN}"
    command(["docker", "exec", cid, "mkdir", "-p",
             f"{remote_root}/extensions/lake_replication", f"{remote_root}/migrations"])
    for source, destination in (
        (EXT_DIR, f"{remote_root}/extensions/lake_replication"),
        (ROOT / "migrations", f"{remote_root}/migrations"),
    ):
        result = command(["docker", "cp", f"{source}/.", f"{cid}:{destination}"])
        if result.returncode:
            raise RuntimeError(result.stderr.strip())
    for target in ("all", "install"):
        result = command(["docker", "exec", "-w",
                          f"{remote_root}/extensions/lake_replication", cid,
                          "make", target])
        if result.returncode:
            raise RuntimeError(result.stderr.strip())

    # session_preload_libraries makes the ProcessUtility_hook active for
    # every future session to this database, matching how pg_lake itself
    # ships (CREATE EXTENSION once, no manual LOAD per statement).
    sql("analytics", "DROP EXTENSION IF EXISTS lake_replication CASCADE")
    sql("analytics", "CREATE EXTENSION lake_replication")
    sql("analytics", "ALTER DATABASE analytics SET session_preload_libraries "
                     "= 'lake_replication'")

    # The launcher background worker (lake_replication_launcher_main)
    # -- the only thing that actually starts a supervisor OS process, see
    # Milestone 27's addendum -- is registered via shared_preload_libraries
    # (already set in compose.yml's command, along with
    # lake_replication.database_name and a raised
    # max_worker_processes) at postmaster startup. A bare `make install`
    # above replaces the .so on disk but does not make the already-running
    # postmaster load the new code -- that needs a restart, exactly the
    # one-time cost a real install documents too.
    restart_postgres_and_wait()


def restart_postgres_and_wait(timeout=60):
    result = command(COMPOSE + ["restart", "postgres"], timeout=timeout)
    if result.returncode:
        raise RuntimeError(result.stderr.strip())
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if command(COMPOSE + ["exec", "-T", "postgres", "pg_isready",
                              "-U", "postgres", "-d", "analytics"]).returncode == 0:
            return
        time.sleep(0.5)
    raise RuntimeError("postgres did not become ready again after restart")


def wait_for(database, statement, expected, timeout=15):
    deadline = time.monotonic() + timeout
    latest = None
    while time.monotonic() < deadline:
        latest = value(database, statement)
        if latest == expected:
            return latest
        time.sleep(0.2)
    return latest


def wait_for_process_gone(cid, pid, timeout=10):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if command(["docker", "exec", cid, "kill", "-0", pid]).returncode != 0:
            return True
        time.sleep(0.2)
    return False


def is_linux_elf(path):
    if not path.exists():
        return False
    with open(path, "rb") as handle:
        return handle.read(4) == b"\x7fELF"


def build_worker_binaries(cid):
    """Builds the four Rust worker binaries and copies them into the lab
    container at WORKER_BIN_DIR. `cargo build` targets the host by default;
    when the host isn't Linux (e.g. this is run from a macOS/Windows dev
    machine, unlike the Linux container), that produces a binary the
    container can't run, so this falls back to cross-building for Linux
    inside a throwaway `rust:bookworm` container against the same source,
    matching the container's own Debian bookworm base.
    """
    supervisor_path = ROOT / "target/debug/lake-replication-supervisor"
    try:
        build = command(["cargo", "build", "--quiet", "--bins"], cwd=ROOT, timeout=180)
        host_build_failed = build.returncode != 0
    except FileNotFoundError:
        host_build_failed = True  # no cargo on this host at all

    if host_build_failed or not is_linux_elf(supervisor_path):
        cross = command([
            "docker", "run", "--rm", "-v", f"{ROOT}:/src", "-w", "/src",
            "-e", "CARGO_HOME=/src/.cargo-linux-build", "rust:bookworm",
            "cargo", "build", "--quiet", "--bins",
        ], timeout=600)
        if cross.returncode:
            raise RuntimeError(cross.stderr.strip())
        if not is_linux_elf(supervisor_path):
            raise RuntimeError("cross-built worker binary is still not a Linux ELF")

    for name in WORKER_BINARIES:
        result = command(["docker", "cp", str(ROOT / "target/debug" / name),
                          f"{cid}:{WORKER_BIN_DIR}/{name}"])
        if result.returncode:
            raise RuntimeError(result.stderr.strip())
        command(["docker", "exec", cid, "chmod", "755", f"{WORKER_BIN_DIR}/{name}"])


def install_migrations():
    installed = value("analytics", """
        SELECT to_regprocedure('lake_replication.create_subscription'
            '(numeric,oid,bigint,name,name,text[])') IS NOT NULL;
    """)
    if installed != "t":
        for migration in sorted((ROOT / "migrations").glob("*.sql")):
            sql("analytics", migration.read_text())
    sql("analytics", (ROOT / "deploy/poc/init/38-monitoring-views.sql").read_text())


def force_delete_subscription(subscription_id):
    sql("analytics", f"""
        DELETE FROM lake_replication.changes WHERE transaction_id IN
            (SELECT transaction_id FROM lake_replication.transactions
              WHERE subscription_id={subscription_id});
        DELETE FROM lake_replication.transactions WHERE subscription_id={subscription_id};
        DELETE FROM lake_replication.batches WHERE subscription_id={subscription_id};
        DELETE FROM lake_replication.initial_copies WHERE subscription_id={subscription_id};
        DELETE FROM lake_replication.relations WHERE subscription_id={subscription_id};
        DELETE FROM lake_replication.checkpoints WHERE subscription_id={subscription_id};
        DELETE FROM lake_replication.journal_maintenance_policies WHERE subscription_id={subscription_id};
        DELETE FROM lake_replication.journal_maintenance_status WHERE subscription_id={subscription_id};
        DELETE FROM lake_replication.service_status WHERE subscription_id={subscription_id};
        DELETE FROM lake_replication.subscriptions WHERE subscription_id={subscription_id};
    """, check_result=False)


def kill_leftover_worker(cid, subscription_id):
    if subscription_id is None or cid is None:
        return
    pid = value("analytics", f"""
        SELECT coalesce(supervisor_pid::text, '')
          FROM lake_replication.service_status WHERE subscription_id={subscription_id}
    """)
    if pid:
        command(["docker", "exec", cid, "kill", "-9", pid], timeout=10)


def cleanup(cid, subscription_id):
    kill_leftover_worker(cid, subscription_id)
    sql("analytics", f"DROP TABLE IF EXISTS public.{TABLE}", check_result=False)
    if subscription_id is not None:
        force_delete_subscription(subscription_id)
    sql("analytics", "DELETE FROM lake_replication.sources", check_result=False)
    sql("application", f"""
        DROP PUBLICATION IF EXISTS {PUBLICATION};
        DROP TABLE IF EXISTS public.{TABLE};
    """, check_result=False)


def main():
    RESULTS.mkdir(parents=True, exist_ok=False)
    subscription_id = None
    cid = None
    exit_code = 1
    try:
        cid = container_id()
        build_and_install_extension(cid)
        build_worker_binaries(cid)
        install_migrations()
        postmaster_start = value("analytics", "SELECT pg_postmaster_start_time()")

        # This project's worker binaries only support exactly one
        # publication end to end (initial-sync matches a single name by
        # SQL equality); a multi-publication CREATE SUBSCRIPTION must be
        # rejected outright, not silently truncated to the first one.
        value("application", f"""
            CREATE TABLE public.{TABLE}_mp1 (id int PRIMARY KEY);
            CREATE TABLE public.{TABLE}_mp2 (id int PRIMARY KEY);
            CREATE PUBLICATION {PUBLICATION}_mp1 FOR TABLE public.{TABLE}_mp1;
            CREATE PUBLICATION {PUBLICATION}_mp2 FOR TABLE public.{TABLE}_mp2;
        """)
        result = sql("analytics", f"""
            CREATE SUBSCRIPTION {SUBSCRIPTION}_mp
              CONNECTION 'host=127.0.0.1 port=5432 dbname=application user=postgres'
              PUBLICATION {PUBLICATION}_mp1, {PUBLICATION}_mp2
              WITH (lake_target = 'iceberg', lake_publication_mode = 'journaled');
        """, check_result=False)
        check("multi-publication CREATE SUBSCRIPTION is rejected outright, "
              "not silently truncated to the first publication",
              result.returncode != 0 and "only support exactly one"
              in (result.stdout + result.stderr), True)
        check("the rejected multi-publication statement left no control-plane row behind",
              value("analytics", f"""
                  SELECT count(*) FROM lake_replication.subscriptions
                   WHERE subscription_name='{SUBSCRIPTION}_mp'
              """), "0")
        sql("application", f"""
            DROP PUBLICATION {PUBLICATION}_mp1;
            DROP PUBLICATION {PUBLICATION}_mp2;
            DROP TABLE public.{TABLE}_mp1;
            DROP TABLE public.{TABLE}_mp2;
        """)

        # WITH (lake_target_schema = '...') overrides the default "public"
        # destination schema initial sync creates missing Iceberg tables in.
        schema_table = f"{TABLE}_schema"
        schema_publication = f"{PUBLICATION}_schema"
        schema_subscription = f"{SUBSCRIPTION}_schema"
        schema_target = f"{RUN}_target"
        value("application", f"""
            CREATE TABLE public.{schema_table} (id bigint PRIMARY KEY);
            CREATE PUBLICATION {schema_publication} FOR TABLE public.{schema_table};
        """)
        value("analytics", f"CREATE SCHEMA {schema_target}")
        sql("analytics", f"""
            CREATE SUBSCRIPTION {schema_subscription}
              CONNECTION 'host=127.0.0.1 port=5432 dbname=application user=postgres'
              PUBLICATION {schema_publication}
              WITH (lake_target = 'iceberg', lake_publication_mode = 'journaled', lake_target_schema = '{schema_target}');
        """)
        schema_subscription_id = int(value("analytics", f"""
            SELECT subscription_id FROM lake_replication.subscriptions
             WHERE subscription_name='{schema_subscription}'
        """))
        check("lake_target_schema routes the destination table into the "
              "named schema, not the public default",
              wait_for("analytics", f"""
                  SELECT c.relkind::text || ':' || s.srvname
                    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                    LEFT JOIN pg_foreign_table ft ON ft.ftrelid=c.oid
                    LEFT JOIN pg_foreign_server s ON s.oid=ft.ftserver
                   WHERE n.nspname='{schema_target}' AND c.relname='{schema_table}'
              """, "f:pg_lake_iceberg", timeout=10), "f:pg_lake_iceberg")
        sql("analytics", f"DROP SUBSCRIPTION {schema_subscription}")
        force_delete_subscription(schema_subscription_id)
        sql("analytics", f"DROP SCHEMA {schema_target} CASCADE")
        sql("application", f"""
            DROP PUBLICATION {schema_publication};
            DROP TABLE public.{schema_table};
        """)

        # One real subscription, start to finish: CREATE SUBSCRIPTION alone
        # both registers it in this project's own control plane (not
        # PostgreSQL's) and starts real replication -- initial copy of the
        # pre-existing row, then live INSERT/UPDATE streaming -- with no
        # separate manual step, the way native CREATE SUBSCRIPTION would
        # spawn its own walreceiver/apply worker.
        value("application", f"""
            CREATE TABLE public.{TABLE} (id bigint PRIMARY KEY, note text);
            INSERT INTO public.{TABLE} VALUES (1, 'one');
            CREATE PUBLICATION {PUBLICATION} FOR TABLE public.{TABLE};
        """)
        real_identity = value("application", """
            SELECT (SELECT system_identifier FROM pg_control_system()) || ':' ||
                   (SELECT oid FROM pg_database WHERE datname=current_database()) || ':' ||
                   (SELECT timeline_id FROM pg_control_checkpoint())
        """)

        result = sql("analytics", f"""
            CREATE SUBSCRIPTION {SUBSCRIPTION}
              CONNECTION 'host=127.0.0.1 port=5432 dbname=application user=postgres'
              PUBLICATION {PUBLICATION}
              WITH (lake_target = 'iceberg', lake_publication_mode = 'journaled');
        """)
        check("hook logs interception before routing to the control plane",
              "lake_replication: intercepted" in (result.stdout + result.stderr), True)
        check("CREATE SUBSCRIPTION reports that it started initial sync and "
              "recorded the supervisor's launch configuration",
              "starting initial sync" in (result.stdout + result.stderr)
              and "recorded launch configuration" in (result.stdout + result.stderr),
              True)

        subscription_id = int(value("analytics", f"""
            SELECT subscription_id FROM lake_replication.subscriptions
             WHERE subscription_name='{SUBSCRIPTION}'
        """))
        check("our own control plane received a real subscription row",
              value("analytics", f"""
                  SELECT slot_name || ':' || publication_names::text
                    FROM lake_replication.subscriptions
                   WHERE subscription_id={subscription_id}
              """), f"{SUBSCRIPTION}:{{{PUBLICATION}}}")
        check("real source identity was discovered via dblink, not stubbed",
              value("analytics", f"""
                  SELECT system_identifier || ':' || database_oid || ':' || timeline
                    FROM lake_replication.sources s
                    JOIN lake_replication.subscriptions sub USING (source_id)
                   WHERE sub.subscription_id={subscription_id}
              """), real_identity)
        check("PostgreSQL's native subscription catalog was never touched",
              value("analytics", f"""
                  SELECT count(*) FROM pg_subscription WHERE subname='{SUBSCRIPTION}'
              """), "0")

        check("subscription reaches streaming on its own (initial sync ran unattended)",
              wait_for("analytics", f"""
                  SELECT state FROM lake_replication.subscriptions
                   WHERE subscription_id={subscription_id}
              """, "streaming", timeout=20), "streaming")
        check("the pre-existing row was copied without any manual step",
              wait_for("analytics", f"SELECT note FROM public.{TABLE} WHERE id=1",
                       "one", timeout=10), "one")

        # The launcher starts the supervisor asynchronously after CREATE
        # commits, so poll for its PID rather than reading it once.
        supervisor_pid = ""
        deadline = time.monotonic() + 10
        while not supervisor_pid and time.monotonic() < deadline:
            supervisor_pid = value("analytics", f"""
                SELECT coalesce(supervisor_pid::text, '') FROM lake_replication.service_status
                 WHERE subscription_id={subscription_id}
            """)
            if not supervisor_pid:
                time.sleep(0.2)
        check("the supervisor is a real, running OS process inside the container",
              command(["docker", "exec", cid, "kill", "-0", supervisor_pid]).returncode, 0)

        value("application", f"""
            INSERT INTO public.{TABLE} VALUES (2, 'two');
            UPDATE public.{TABLE} SET note='ONE-updated' WHERE id=1;
        """)
        check("ongoing INSERT/UPDATE replicate live, with no manual worker invocation",
              wait_for("analytics", f"""
                  SELECT string_agg(id || '=' || note, ',' ORDER BY id)
                    FROM public.{TABLE}
              """, "1=ONE-updated,2=two", timeout=10), "1=ONE-updated,2=two")

        check("monitoring view catches up to zero unflushed rows once the "
              "supervisor's next cycle publishes them",
              wait_for("analytics", f"""
                  SELECT unflushed_inserts || ':' || unflushed_updates
                    FROM crunchy_iceberg.stat_subscription_rel
                   WHERE subscription_id={subscription_id}
              """, "0:0", timeout=10), "0:0")
        check("monitoring view reports a real flush timestamp, duration, and lsn",
              value("analytics", f"""
                  SELECT (last_flush_time IS NOT NULL) || ':' ||
                         (last_flush_duration IS NOT NULL) || ':' ||
                         (last_flush_lsn IS NOT NULL)
                    FROM crunchy_iceberg.stat_subscription
                   WHERE subscription_id={subscription_id}
              """), "true:true:true")

        result = sql("analytics", f"""
            ALTER SUBSCRIPTION {SUBSCRIPTION} DISABLE;
        """)
        check("ALTER SUBSCRIPTION DISABLE is intercepted and routed to a graceful stop",
              "intercepted ALTER SUBSCRIPTION" in (result.stdout + result.stderr), True)
        check("the supervisor is actually gone after DISABLE",
              wait_for_process_gone(cid, supervisor_pid), True)

        value("application", f"INSERT INTO public.{TABLE} VALUES (3, 'three-while-disabled')")

        result = sql("analytics", f"""
            ALTER SUBSCRIPTION {SUBSCRIPTION} ENABLE;
        """)
        check("ALTER SUBSCRIPTION ENABLE is intercepted and restarts the supervisor",
              "intercepted ALTER SUBSCRIPTION" in (result.stdout + result.stderr)
              and "restarting the supervisor" in (result.stdout + result.stderr), True)
        check("a row inserted while disabled is replicated once re-enabled, "
              "with no manual worker invocation",
              wait_for("analytics", f"""
                  SELECT string_agg(id || '=' || note, ',' ORDER BY id)
                    FROM public.{TABLE}
              """, "1=ONE-updated,2=two,3=three-while-disabled", timeout=10),
              "1=ONE-updated,2=two,3=three-while-disabled")

        supervisor_pid = value("analytics", f"""
            SELECT supervisor_pid FROM lake_replication.service_status
             WHERE subscription_id={subscription_id}
        """)
        check("re-enabling started a genuinely new supervisor process",
              command(["docker", "exec", cid, "kill", "-0", supervisor_pid]).returncode, 0)

        result = sql("analytics", f"""
            DROP SUBSCRIPTION {SUBSCRIPTION};
        """)
        check("DROP SUBSCRIPTION is intercepted and completes without error",
              "intercepted DROP SUBSCRIPTION" in (result.stdout + result.stderr)
              and result.returncode == 0, True)
        check("DROP SUBSCRIPTION did not crash the cluster "
              "(postmaster start time is unchanged)",
              value("analytics", "SELECT pg_postmaster_start_time()"), postmaster_start)
        check("the (re-enabled) supervisor process is actually gone after DROP",
              command(["docker", "exec", cid, "kill", "-0", supervisor_pid]).returncode != 0,
              True)
        check("the control-plane row is actually gone after DROP",
              value("analytics", f"""
                  SELECT count(*) FROM lake_replication.subscriptions
                   WHERE subscription_id={subscription_id}
              """), "0")
        check("the source-side replication slot was dropped for real, not left behind",
              value("application", f"""
                  SELECT count(*) FROM pg_replication_slots
                   WHERE slot_name='{SUBSCRIPTION}'
              """), "0")
        check("source cleanup and connection rows are removed together",
              value("analytics", f"""
                  SELECT (SELECT count(*) FROM lake_replication.pending_cleanup
                           WHERE subscription_id={subscription_id}) +
                         (SELECT count(*) FROM lake_replication.source_connections
                           WHERE subscription_id={subscription_id})
              """), "0")
        subscription_id = None

        EVIDENCE["status"] = "passed"
        exit_code = 0
    except Exception as exc:
        EVIDENCE["status"] = "error"
        EVIDENCE["error"] = str(exc)
        print(f"ERROR: {exc}", file=sys.stderr)
    finally:
        cleanup(cid, subscription_id)
        (RESULTS / "results.json").write_text(json.dumps(EVIDENCE, indent=2) + "\n")
        print(f"Evidence: {RESULTS}", flush=True)
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
