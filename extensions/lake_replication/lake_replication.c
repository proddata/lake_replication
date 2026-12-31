/*
 * PostgreSQL integration for CREATE/ALTER/DROP SUBSCRIPTION statements
 * that target this project's own Iceberg replication control plane
 * (lake_replication.*) via ProcessUtility_hook, instead of letting
 * PostgreSQL's real subscription/slot/apply-worker machinery run at all.
 *
 * - CREATE SUBSCRIPTION ... WITH (lake_target = 'iceberg') is claimed by
 *   this hook. The source system identity is discovered for real, via
 *   dblink against the statement's own CONNECTION string, then handed to
 *   lake_replication.create_subscription(). The long-running supervisor
 *   starts and retries initial sync after the creating transaction commits.
 *   The supervisor is not spawned directly: this statement records the
 *   subscription's launch configuration (record_worker_launch_config); a
 *   separate, permanently-running launcher background worker
 *   (lake_replication_launcher_main, registered per database through
 *   pg_extension_base) notices the new
 *   configuration on its own and starts the supervisor as a genuine
 *   PostgreSQL background worker it supervises directly, the way native
 *   CREATE SUBSCRIPTION would spawn its own walreceiver/apply worker under
 *   the postmaster -- this project just does it with its own binary
 *   instead of core's, and by way of one extra indirection (the launcher)
 *   rather than the postmaster spawning it straight from this statement.
 *   See the big comment above lake_replication_launcher_main for
 *   why that indirection is required, not just convenient.
 * - ALTER/DROP SUBSCRIPTION are claimed only when `subname` matches a
 *   subscription this hook already created (looked up by name in
 *   lake_replication.subscriptions); anything else falls through
 *   unchanged, so ordinary native subscriptions keep working. DROP drops
 *   the source-side replication slot for real (via a second dblink
 *   connection, using conninfo recorded at CREATE time in this
 *   extension's protected lake_replication.source_connections table -- see
 *   drop_source_slot), deletes the worker_launch_config row (the
 *   launcher's authoritative signal to stop and permanently retire that
 *   supervisor), and tears down the control-plane rows -- all as one fast
 *   statement that never waits for the actual OS process to exit; the
 *   launcher does that asynchronously.
 *
 * LAKE_SOURCE_ADDRESS is the real host:port the CONNECTION string's own
 * dblink connection used to reach the source (inet_server_addr()/
 * inet_server_port()), correct whether the source is local or genuinely
 * remote. LAKE_DESTINATION_ADDRESS stays loopback deliberately: the
 * workers this hook spawns always run alongside this same instance
 * regardless of where the source is, so only its port is discovered
 * (current_setting('port')), not a routable address.
 *
 * Any statement not claimed by the rules above falls through to
 * standard_ProcessUtility (or the next hook) unmodified.
 *
 * ALTER SUBSCRIPTION ... ENABLE restarts a stopped subscription by
 * flipping worker_launch_config.desired_state back to 'running' -- see
 * handle_enable_subscription. The launcher notices and registers a fresh
 * supervisor. Completed subscriptions resume streaming; incomplete initial
 * copies restart against a fresh snapshot. No dblink round trip is needed:
 * source_address and everything else the supervisor needs were recorded
 * durably in worker_launch_config at CREATE SUBSCRIPTION time. A
 * subscription created before that tracking existed cannot be restarted
 * this way.
 *
 * pg_extension_base owns database/extension worker lifetime. Each installed
 * database gets one launcher, which retains the dynamic subscription handles
 * in long-lived memory and retires their wrappers before replacement. The
 * legacy database_name setting is accepted but no longer selects a database.
 *
 * CREATE SUBSCRIPTION naming more than one publication is rejected with a
 * clear error rather than silently applying only the first: this
 * project's own worker binaries only support exactly one publication
 * end to end (lake-replication-initial-sync matches a single publication
 * name by SQL equality against pg_publication_tables, and the wire
 * protocol's publication_names option is populated from the same single
 * value), so accepting the statement and quietly dropping the rest would
 * be a silent correctness bug, not a convenience. (PostgreSQL 18's
 * CreateSubscriptionStmt also has no SERVER-form -- that grammar exists
 * only in newer/devel PostgreSQL branches, not the pinned version this
 * project builds against, so it is not a gap here at all.)
 *
 * WITH (lake_target_schema = '...') overrides the default destination
 * schema ("public") that lake-replication-initial-sync creates missing
 * Iceberg tables in. It is stored durably for incomplete-copy recovery.
 *
 * Known limitations, in addition to the ones noted inline below:
 * - the worker binaries are expected at /usr/local/bin/lake-replication-*;
 *   the release bundle installs them alongside this shared library.
 *
 * Authorization: every statement this hook claims (CREATE/ALTER/DROP
 * SUBSCRIPTION ... WITH (lake_target = 'iceberg')) requires the calling
 * role to be superuser, a delegated native operator for its binding, or
 * a member of the lake_replication_admin role this
 * extension's install script creates -- see RequireAuthorized. Without
 * this, any role that could load the extension and issue the statement
 * would get dblink-based access to whatever source the CONNECTION string
 * names, and the ability to spawn OS processes as this backend's user, at
 * whatever privilege the SPI calls below run with (invoker rights: this
 * hook runs inline in the calling backend, not as SECURITY DEFINER).
 *
 * Credential handling: the CONNECTION string is stored in source_connections
 * for source slot cleanup. Its user and password are also extracted for the
 * workers. Migration 0019 enables row-level security on that table because
 * pg_read_all_data overrides ordinary table ACLs. Only the admin policy and
 * the restricted worker getter expose its rows. The extension installer and
 * superusers remain trusted, as with native PostgreSQL subscriptions.
 *
 * A superuser caller can omit the password from CONNECTION entirely and
 * let dblink's underlying libpq connection resolve it from a ~/.pgpass
 * file (or PGPASSFILE) or a connection service file belonging to the OS
 * user running this PostgreSQL instance -- dblink imposes no restriction
 * on a superuser caller. A non-superuser lake_replication_admin member
 * cannot do this: dblink's own dblink_security_check refuses any
 * non-superuser connection unless PQconnectionUsedPassword() reports the
 * server actually verified a password (or GSSAPI-delegated credentials)
 * during the handshake -- a password merely present in the string is not
 * enough, and "trust"/"peer" auth on the source never satisfies this
 * check no matter what the string contains. In practice this means a
 * non-superuser can only use this hook against a source that requires
 * real password authentication (e.g. SCRAM, see Milestone 22), and the
 * ordinary connection is stored in source_connections. CONNECTION 'lake_local'
 * instead keeps the source secret in private, worker-bound runtime state.
 *
 * Worker stdout/stderr go to lake_replication.log_directory
 * (default a private directory under DataDir), one file per subscription; SUSET so an
 * unprivileged session cannot redirect a spawned worker's log output
 * before calling CREATE SUBSCRIPTION.
 *
 * Launcher-managed workers fetch source credentials through the destination
 * SQL connection and read optional destination credentials/TLS settings from
 * lake_replication.credential_file. Only a path and subscription ID are passed
 * through execve(); no password is placed in the worker environment.
 */
#include "postgres.h"
#include "access/table.h"
#include "access/tableam.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "fmgr.h"
#include "funcapi.h"
#include "tcop/utility.h"
#include "utils/snapmgr.h"
#include "nodes/parsenodes.h"
#include "nodes/pg_list.h"
#include "commands/defrem.h"
#include "commands/dbcommands.h"
#include "commands/extension.h"
#include "parser/parser.h"
#include "executor/spi.h"
#include "catalog/dependency.h"
#include "catalog/namespace.h"
#include "catalog/objectaccess.h"
#include "catalog/pg_class.h"
#include "catalog/pg_extension.h"
#include "catalog/pg_type_d.h"
#include "utils/builtins.h"
#include "utils/array.h"
#include "utils/acl.h"
#include "utils/guc.h"
#include "utils/hsearch.h"
#include "utils/json.h"
#include "utils/lsyscache.h"
#include "utils/fmgrprotos.h"
#include "utils/memutils.h"
#include "utils/timestamp.h"
#include "miscadmin.h"
#include "lib/stringinfo.h"
#include "postmaster/bgworker.h"
#include "storage/fd.h"
#include "storage/latch.h"
#include "storage/lmgr.h"
#include "storage/lock.h"
#include "storage/ipc.h"
#include <libpq-fe.h>

#include <fcntl.h>
#include <sys/prctl.h>
#include <signal.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>
#include "secure_log.h"
#include "source_tls.h"

PG_MODULE_MAGIC;

#define WORKER_BIN_DIR "/usr/local/bin"
#define ADMIN_ROLE_NAME "lake_replication_admin"

static ProcessUtility_hook_type prev_ProcessUtility = NULL;
static object_access_hook_type prev_object_access = NULL;
static char *LogDirectory = "";
static char *LauncherDatabaseName = NULL;
static char *LegacyDatabaseName = NULL;
static int InitialCopyPauseMs = 40;
static int PublishIntervalMs = 0;
static bool GroupIndependentInserts = false;
/* Own the Rust process group and reap descendants before retiring a wrapper. */
static pid_t LauncherSupervisorPid = 0;
static volatile sig_atomic_t LauncherWorkerTerminated = false;
static MemoryContext LauncherHandleContext = NULL;

/* A copied operator GRANT must remain an operator change for pg_dump, not
 * become pg_init_privs for a fresh extension install. Limit the context switch
 * to one GRANT during this extension's own upgrade and restore it on ERROR.
 * Core GRANT still performs authorization and dependency bookkeeping.
 */
PG_FUNCTION_INFO_V1(lake_replication_migration_grant);

Datum
lake_replication_migration_grant(PG_FUNCTION_ARGS)
{
    char *sql = text_to_cstring(PG_GETARG_TEXT_PP(0));
    List *statements = raw_parser(sql, RAW_PARSE_DEFAULT);
    bool saved_creating_extension = creating_extension;
    RawStmt *raw;

    if (!creating_extension || CurrentExtensionObject != get_extension_oid("lake_replication", true))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("operator grant transfer is only valid during lake_replication installation or upgrade")));
    if (list_length(statements) != 1)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("one GRANT is required")));
    raw = linitial_node(RawStmt, statements);
    if (!IsA(raw->stmt, GrantStmt) || !((GrantStmt *) raw->stmt)->is_grant)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("one GRANT is required")));
    if (SPI_connect() != SPI_OK_CONNECT)
        elog(ERROR, "could not connect SPI for operator grant transfer");
    PG_TRY();
    {
        creating_extension = false;
        if (SPI_execute(sql, false, 0) != SPI_OK_UTILITY)
            elog(ERROR, "operator grant transfer did not execute a GRANT");
    }
    PG_FINALLY();
    {
        creating_extension = saved_creating_extension;
    }
    PG_END_TRY();
    SPI_finish();
    PG_RETURN_VOID();
}

static void
LauncherWorkerSigterm(SIGNAL_ARGS)
{
    int saved_errno = errno;

    LauncherWorkerTerminated = true;
    SetLatch(MyLatch);
    errno = saved_errno;
}

static void
LauncherWorkerSigchld(SIGNAL_ARGS)
{
    int saved_errno = errno;

    /* Reap in ordinary control flow, never in the signal handler. */
    SetLatch(MyLatch);
    errno = saved_errno;
}

static pid_t
LauncherWaitSupervisor(pid_t child, int *status, TimestampTz deadline)
{
    for (;;)
    {
        pid_t waited;

        /* Reset before checking waitpid/termination to avoid lost wakeups. */
        ResetLatch(MyLatch);
        if (LauncherWorkerTerminated)
            proc_exit(0); /* before_shmem_exit owns cancellation and reaping. */
        CHECK_FOR_INTERRUPTS();
        waited = waitpid(child, status, WNOHANG);
        if (waited > 0 || (waited < 0 && errno != EINTR))
            return waited;
        if (waited == 0)
        {
            long timeoutMs = 0;
            int events = WL_LATCH_SET | WL_EXIT_ON_PM_DEATH;

            if (deadline != 0)
            {
                timeoutMs = TimestampDifferenceMilliseconds(GetCurrentTimestamp(), deadline);
                if (timeoutMs == 0)
                    return 0;
                events |= WL_TIMEOUT;
            }
            (void) WaitLatch(MyLatch, events, timeoutMs, 0);
        }
    }
}

static void
LauncherStopSupervisor(int code, Datum arg)
{
    int status;
    int attempt;
    pid_t child = LauncherSupervisorPid;

    (void) code;
    (void) arg;
    if (child <= 0)
        return;
    LauncherSupervisorPid = 0;
    /* All Rust descendants inherit this private group. Resume stopped children
     * so TERM can work. Poll only during bounded shutdown, never steady state. */
    kill(-child, SIGTERM);
    kill(-child, SIGCONT);
    for (attempt = 0; attempt < 100; attempt++)
    {
        pid_t reaped;

        do
        {
            reaped = waitpid(-1, &status, WNOHANG);
        } while (reaped > 0);
        if (reaped < 0 && errno == ECHILD)
            return;
        pg_usleep(10000L);
    }
    kill(-child, SIGKILL);
    for (;;)
    {
        if (waitpid(-1, &status, 0) > 0)
            continue;
        if (errno != EINTR)
            break;
    }
}

static char *CredentialFile = NULL;
static bool AllowLegacyBindingUpgrade = false;
static int	LauncherNaptimeMs = 1000;

static bool
check_log_directory(char **newValue, void **extra, GucSource source)
{
	(void) extra;
	(void) source;
	if (*newValue != NULL && (*newValue)[0] != '\0' && (*newValue)[0] != '/')
	{
		GUC_check_errdetail("lake_replication.log_directory must be an absolute path or empty");
		return false;
	}
	return true;
}

static bool
check_credential_file(char **newValue, void **extra, GucSource source)
{
	(void) extra;
	(void) source;
	if (*newValue != NULL && (*newValue)[0] != '\0' && (*newValue)[0] != '/')
	{
		GUC_check_errdetail("lake_replication.credential_file must be an absolute path");
		return false;
	}
	return true;
}

static void
require_absolute_credential_file(const char *path)
{
	if (path != NULL && path[0] != '\0' && path[0] != '/')
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("lake_credential_file must be an absolute path")));
}

/*
 * TrackedWorker maps a subscription_id to the BackgroundWorkerHandle the
 * launcher itself obtained by registering that subscription's supervisor.
 * A BackgroundWorkerHandle is only meaningful to the backend that created
 * it (see the launcher-vs-handle-lifetime note above
 * lake_replication_launcher_main) -- this table, kept in the
 * launcher's own long-lived memory, is what makes DROP/ALTER SUBSCRIPTION
 * from an entirely different, later session able to stop a supervisor the
 * launcher started possibly hours earlier: that later session never touches
 * a handle at all, it only ever writes a row to worker_launch_config for
 * the launcher to notice.
 */
typedef struct TrackedWorker
{
	int64		subscriptionId;
	int64		configGeneration;
	BackgroundWorkerHandle *handle;
	bool		seenThisCycle;
}			TrackedWorker;

static volatile sig_atomic_t LauncherGotSigterm = false;

static void
LauncherSigtermHandler(SIGNAL_ARGS)
{
	LauncherGotSigterm = true;
	SetLatch(MyLatch);
}

/*
 * bgw_function_name entry points, looked up by dlsym() in a freshly forked
 * postmaster child that has not run this file's other code at all -- they
 * need external linkage and PGDLLEXPORT despite this translation unit
 * otherwise building with -fvisibility=hidden, and a declaration here keeps
 * -Wmissing-prototypes happy since they are declared only here.
 */
extern PGDLLEXPORT void lake_replication_launcher_main(Datum main_arg);
extern PGDLLEXPORT void lake_replication_worker_main(Datum main_arg);
extern PGDLLEXPORT void lake_replication_spill_cleanup_main(Datum main_arg);

PG_FUNCTION_INFO_V1(lake_replication_base_launcher);

Datum
lake_replication_base_launcher(PG_FUNCTION_ARGS)
{
	StartTransactionCommand();
	LauncherDatabaseName = MemoryContextStrdup(TopMemoryContext,
											get_database_name(MyDatabaseId));
	CommitTransactionCommand();
	lake_replication_launcher_main((Datum) 0);
	/* Base workers use the return value, not bgw_restart_time. */
	PG_RETURN_INT64(1000);
}

/*
 * Require effective administrator privileges, matching pg_has_role(...,
 * 'USAGE') in the SQL helpers. Called at the top of every CREATE/ALTER/
 * DROP SUBSCRIPTION handler this hook claims, before anything else (dblink
 * connection, SPI writes, or spawning a process) happens.
 */
static bool
native_operator(void)
{
    Oid role = get_role_oid("lake_replication_native_operator", true);

    return !superuser() && OidIsValid(role) && has_privs_of_role(GetUserId(), role);
}

static void
RequireAuthorized(const char *action)
{
	Oid			adminRoleOid;

	if (superuser())
		return;

	adminRoleOid = get_role_oid(ADMIN_ROLE_NAME, true);
	if (OidIsValid(adminRoleOid) && has_privs_of_role(GetUserId(), adminRoleOid))
		return;

	ereport(ERROR,
			(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
			 errmsg("must be superuser or have privileges of role \"%s\" to %s",
					ADMIN_ROLE_NAME, action)));
}

static char *
get_string_option(List *options, const char *name)
{
	ListCell   *lc;

	foreach(lc, options)
	{
		DefElem    *def = (DefElem *) lfirst(lc);

		if (strcmp(def->defname, name) == 0)
			return defGetString(def);
	}
	return NULL;
}

static bool
get_bool_option(List *options, const char *name, bool defaultValue)
{
	ListCell   *lc;

	foreach(lc, options)
	{
		DefElem    *def = (DefElem *) lfirst(lc);

		if (strcmp(def->defname, name) == 0)
			return defGetBoolean(def);
	}
	return defaultValue;
}

/* A single use, backend-local authorization for one fixed SPI call. Source
 * discovery always runs as the invoker. No user SQL runs inside this gate. */
static const char *NativeAdminAction = NULL;

PG_FUNCTION_INFO_V1(lake_replication_native_admin_action);
Datum
lake_replication_native_admin_action(PG_FUNCTION_ARGS)
{
    const char *action = NativeAdminAction;

    NativeAdminAction = NULL;
    if (!action)
        PG_RETURN_NULL();
    PG_RETURN_TEXT_P(cstring_to_text(action));
}

static void
run_native_admin_action(const char *action, const char *query)
{
    if (NativeAdminAction || GetUserId() != GetSessionUserId())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                        errmsg("native delegation requires a direct operator login")));
    PG_TRY();
    {
        NativeAdminAction = action;
        if (SPI_execute(query, false, 1) != SPI_OK_SELECT || SPI_processed != 1 || NativeAdminAction)
            elog(ERROR, "lake_replication: delegated native operation failed");
    }
    PG_FINALLY();
    {
        NativeAdminAction = NULL;
    }
    PG_END_TRY();
}

static bool
delegated_native(int64 id)
{
    if (superuser())
        return false;
    if (native_operator() && !has_privs_of_role(GetUserId(), get_role_oid(ADMIN_ROLE_NAME, false)))
        return true;
    if (SPI_execute("SELECT 1 WHERE pg_catalog.to_regprocedure('lake_replication.admin_subscription_id(name)') IS NOT NULL",
                    true, 1) != SPI_OK_SELECT || SPI_processed != 1)
        return false;
    return SPI_execute(psprintf(
        "SELECT 1 FROM lake_replication.native_subscription_status WHERE subscription_id=%lld",
        (long long) id), true, 1) == SPI_OK_SELECT && SPI_processed == 1;
}

/*
 * lake_subscription_id looks up a subscription this hook previously
 * created, by name. Returns the id, or -1 if there is no such row (meaning
 * the statement belongs to a real, unrelated subscription and must fall
 * through untouched). Must be called with SPI already connected.
 */
static int64
lake_subscription_id(const char *subname)
{
	StringInfoData buf;
	int64		result = -1;

	initStringInfo(&buf);
	if (!superuser() && (native_operator() || has_privs_of_role(GetUserId(), get_role_oid(ADMIN_ROLE_NAME, false))) &&
        SPI_execute("SELECT 1 WHERE pg_catalog.to_regprocedure('lake_replication.admin_subscription_id(name)') IS NOT NULL",
                    true, 1) == SPI_OK_SELECT && SPI_processed == 1)
    {
        appendStringInfo(&buf, "SELECT lake_replication.admin_subscription_id(%s::name)",
                         quote_literal_cstr(subname));
    }
    else
    {
        appendStringInfo(&buf,
					 "SELECT subscription_id FROM lake_replication.subscriptions "
					 "WHERE subscription_name = %s", quote_literal_cstr(subname));
    }
	if (SPI_execute(buf.data, true, 0) == SPI_OK_SELECT && SPI_processed == 1)
	{
		bool		isnull;
		Datum		value = SPI_getbinval(SPI_tuptable->vals[0],
											  SPI_tuptable->tupdesc, 1, &isnull);

		if (!isnull)
			result = DatumGetInt64(value);
	}
	return result;
}

/*
 * discover_source_identity connects to `conninfo` via dblink and reads the
 * real system_identifier/database_oid/timeline of that source, the same
 * three values every other probe in this project fetches from
 * pg_control_system()/pg_control_checkpoint(); the source's own database
 * name (so the spawned workers connect to the same database this
 * statement's CONNECTION string pointed at, without re-parsing conninfo);
 * and the real "host:port" the dblink connection actually used to reach
 * it (inet_server_addr()/inet_server_port(), correct whether the source
 * is local or a genuinely remote cluster, unlike guessing from conninfo).
 * Must be called with SPI already connected. Raises an error if the
 * source is unreachable or the dblink extension cannot be created.
 */
static char *
secure_source_conninfo(const char *conninfo)
{
	LakeSourceTls policy;
	const char *error = lake_source_tls_policy(conninfo, &policy);
	PQconninfoOption *option;
	StringInfoData secured;

	if (error != NULL)
	{
		PQconninfoFree(policy.options);
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("lake_replication: %s", error)));
	}
	/* Explicit trailing values override libpq environment/service defaults.
	 * GSS encryption must not bypass certificate/hostname verification. */
	initStringInfo(&secured);
	/* Serialize parsed options so URI and keyword inputs behave identically. */
	for (option = policy.options; option->keyword != NULL; option++)
	{
		const char *value;

		if (option->val == NULL || strcmp(option->keyword, "sslmode") == 0 ||
			strcmp(option->keyword, "gssencmode") == 0)
			continue;
		appendStringInfo(&secured, "%s='", option->keyword);
		for (value = option->val; *value != '\0'; value++)
		{
			if (*value == '\'' || *value == '\\')
				appendStringInfoChar(&secured, '\\');
			appendStringInfoChar(&secured, *value);
		}
		appendStringInfoString(&secured, "' ");
	}
	appendStringInfo(&secured, "sslmode=%s gssencmode=disable", policy.mode);
	PQconninfoFree(policy.options);
	return secured.data;
}

PG_FUNCTION_INFO_V1(lake_replication_source_tls_settings);
Datum
lake_replication_source_tls_settings(PG_FUNCTION_ARGS)
{
	Oid argtypes[1] = {INT8OID};
	Datum args[1] = {PG_GETARG_DATUM(0)};
	Datum values[3];
	char *stored;
	char *conninfo;
	LakeSourceTls policy;
	const char *error;

	SPI_connect();
	if (SPI_execute_with_args(
		"SELECT conninfo FROM lake_replication.source_connections WHERE subscription_id=$1",
		1, argtypes, args, NULL, true, 1) != SPI_OK_SELECT || SPI_processed != 1)
		ereport(ERROR, (errmsg("lake_replication: source TLS policy is unavailable")));
	stored = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
	if (stored == NULL)
		ereport(ERROR, (errmsg("lake_replication: source TLS policy is unavailable")));
	conninfo = SPI_palloc(strlen(stored) + 1);
	strcpy(conninfo, stored);
	SPI_finish();
	error = lake_source_tls_policy(conninfo, &policy);
	pfree(conninfo);
	if (error != NULL)
	{
		PQconninfoFree(policy.options);
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("lake_replication: %s", error)));
	}
	values[0] = CStringGetTextDatum(policy.mode);
	values[1] = CStringGetTextDatum(policy.root == NULL ? "" : policy.root);
	values[2] = CStringGetTextDatum(policy.host);
	PQconninfoFree(policy.options);
	PG_RETURN_ARRAYTYPE_P(construct_array(values, 3, TEXTOID, -1, false, 'i'));
}

/* Keep local source discovery under invoker rights. Build the entire
 * connection here so a stored password can only go to this primary. */
static void
append_local_option(StringInfo out, const char *key, const char *value)
{
	appendStringInfo(out, " %s='", key);
	for (; *value; value++)
	{
		if (*value == '\'' || *value == '\\')
			appendStringInfoChar(out, '\\');
		appendStringInfoChar(out, *value);
	}
	appendStringInfoChar(out, '\'');
}

static char *
native_local_connection(const char *worker)
{
	StringInfoData conn;
	char *login;
	char *password;

	run_native_admin_action("discover", psprintf(
		"SELECT login,secret FROM lake_replication.local_source_login(%s::pg_catalog.name)",
		quote_literal_cstr(worker)));
	login = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
	password = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2);
	if (!login || !password || !password[0])
		elog(ERROR, "lake_replication: local login unavailable");
	initStringInfo(&conn);
	appendStringInfo(&conn, "host=127.0.0.1 hostaddr=127.0.0.1 port=%s "
					 "sslmode=disable gssencmode=disable require_auth=scram-sha-256",
					 GetConfigOption("port", false, false));
	append_local_option(&conn, "dbname", get_database_name(MyDatabaseId));
	append_local_option(&conn, "user", login);
	append_local_option(&conn, "password", password);
	explicit_bzero(password, strlen(password));
	return conn.data;
}

static void
discover_source_identity(const char *conninfo, char **outSystemIdentifier,
						 char **outDatabaseOid, char **outTimeline,
						 char **outDatabaseName, char **outSourceAddress,
						 char **outSourceUser)
{
	StringInfoData buf;
	Oid argtypes[1] = {TEXTOID};
	Datum values[1] = {CStringGetTextDatum(secure_source_conninfo(conninfo))};
	char	   *host;
	char	   *port;

	char *schema;

	/* Never send credentials to an unqualified function on the caller's path. */
	if (SPI_execute(
			"SELECT n.nspname FROM pg_catalog.pg_extension e "
			"JOIN pg_catalog.pg_namespace n ON n.oid=e.extnamespace "
			"JOIN pg_catalog.pg_depend d ON d.refclassid='pg_catalog.pg_extension'::pg_catalog.regclass "
			"AND d.refobjid=e.oid AND d.deptype='e' AND d.classid='pg_catalog.pg_proc'::pg_catalog.regclass "
			"JOIN pg_catalog.pg_proc p ON p.oid=d.objid AND p.pronamespace=n.oid "
			"WHERE e.extname='dblink' AND p.proname='dblink' AND p.pronargs=2 "
			"AND p.proargtypes[0]='pg_catalog.text'::pg_catalog.regtype "
			"AND p.proargtypes[1]='pg_catalog.text'::pg_catalog.regtype",
			true, 1) != SPI_OK_SELECT || SPI_processed != 1)
		elog(ERROR, "lake_replication: installed dblink(text,text) unavailable");
	schema = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
	initStringInfo(&buf);
	appendStringInfo(&buf,
					 "SELECT identity.system_identifier, identity.database_oid, "
					 "identity.timeline, identity.database_name, "
					 "identity.host, identity.port, identity.source_user FROM %s.dblink($1, "
					 "'SELECT system_identifier, "
					 "(SELECT oid FROM pg_database WHERE datname = current_database()), "
					 "(SELECT timeline_id FROM pg_control_checkpoint()), "
					 "current_database(), "
					 "host(inet_server_addr()), inet_server_port(), current_user "
					 "FROM pg_control_system()'::pg_catalog.text) "
					 "AS identity(system_identifier numeric, database_oid oid, "
					 "timeline bigint, database_name text, host text, port int, source_user text)",
					 quote_identifier(schema));

	if (SPI_execute_with_args(buf.data, 1, argtypes, values, NULL, true, 1) != SPI_OK_SELECT ||
		SPI_processed != 1)
		elog(ERROR,
			 "lake_replication: could not discover the source identity "
			 "via dblink");

	*outSystemIdentifier = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
	*outDatabaseOid = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2);
	*outTimeline = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 3);
	*outDatabaseName = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 4);
	host = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 5);
	port = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 6);
	*outSourceUser = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 7);
	if (host == NULL || port == NULL)
		elog(ERROR,
			 "lake_replication: source connection did not "
			 "report a TCP address (inet_server_addr() is NULL for non-TCP "
			 "connections, e.g. a unix socket)");
	*outSourceAddress = psprintf("%s:%s", host, port);
}

/*
 * build_worker_env allocates a NULL-terminated envp array (each entry
 * palloc'd via psprintf, so it lives in the current SPI/portal memory
 * context and does not need manual freeing here) with everything
 * lake-replication-initial-sync and lake-replication-supervisor need to
 * run inside this same PostgreSQL instance and pick up the subscription
 * this hook just created.
 */
static char **
build_worker_env(int64 subscriptionId, const char *slotName,
				 const char *publicationName, const char *sourceDatabase,
				 const char *destinationDatabase, const char *sourceAddress,
				 const char *destinationAddress, const char *destinationSchema,
				 const char *credentialFile, int64 configGeneration,
				 bool createSlot, const char *publicationMode, bool sqlLogin)
{
	char	  **envp = palloc(19 * sizeof(char *));
	int			i = 0;

	envp[i++] = psprintf("LAKE_SLOT=%s", slotName);
	envp[i++] = psprintf("LAKE_CREATE_SLOT=%d", createSlot ? 1 : 0);
	envp[i++] = psprintf("LAKE_PUBLICATION_MODE=%s", publicationMode);
	envp[i++] = psprintf("LAKE_PUBLICATION=%s", publicationName);
	envp[i++] = psprintf("LAKE_SUBSCRIPTION_ID=%lld", (long long) subscriptionId);
	envp[i++] = pstrdup("LAKE_LOAD_SOURCE_CREDENTIALS=1");
	envp[i++] = psprintf("LAKE_CONFIG_GENERATION=%lld", (long long) configGeneration);
	envp[i++] = pstrdup("LAKE_DISCOVER_PUBLICATION=1");
	envp[i++] = psprintf("LAKE_DESTINATION_SCHEMA=%s", destinationSchema);
	envp[i++] = pstrdup("LAKE_CREATE_TABLES_USING_ICEBERG=1");
	envp[i++] = pstrdup("LAKE_TYPE_MAPPING_VERSION=1");
	envp[i++] = psprintf("LAKE_SOURCE_ADDRESS=%s", sourceAddress);
	envp[i++] = psprintf("LAKE_DESTINATION_ADDRESS=%s", destinationAddress);
	envp[i++] = psprintf("LAKE_SOURCE_DATABASE=%s", sourceDatabase);
	envp[i++] = psprintf("LAKE_DESTINATION_DATABASE=%s", destinationDatabase);

	/*
	 * The supervisor polls stop state independently of receiver lifetime.
	 * This socket timeout is a feedback tick for its persistent receiver;
	 * quiet decoding must not reconnect and restart the same source WAL.
	 */
	envp[i++] = pstrdup("LAKE_RECEIVER_IDLE_TIMEOUT_MS=200");
	envp[i++] = pstrdup("LAKE_SUPERVISOR_POLL_MS=100");
	if (sqlLogin)
        envp[i++] = pstrdup("LAKE_NATIVE_LOGIN_STDIN=1");
    else if (credentialFile != NULL && credentialFile[0] != '\0')
		envp[i++] = psprintf("LAKE_CREDENTIAL_FILE=%s", credentialFile);
	envp[i++] = NULL;
	Assert(i <= 19);
	return envp;
}

/*
 * lake_replication_worker_main is the bgw_function_name every
 * per-subscription supervisor background worker runs. Deliberately thin:
 * connect to the database named in bgw_extra, look up this subscription's
 * non-secret launch configuration (recorded once at CREATE SUBSCRIPTION
 * time -- see worker_launch_config in migration 0018), then execve() into the
 * real lake-replication-supervisor binary, replacing this process's image
 * entirely. From that point on the postmaster is supervising the real
 * supervisor binary directly, under this same PID: bgw_restart_time (set
 * by the launcher at registration) makes the postmaster restart it
 * automatically if it ever exits non-zero or dies by signal, with no code
 * here or in the launcher needing to notice or react.
 *
 * No SPI writes happen here, and a lookup failure just logs and exits --
 * this process is a background worker the postmaster itself launched, so
 * an uncaught ERROR here is reported as this worker's own crash (and
 * triggers the same automatic restart as any other failure) rather than
 * being surfaced to any waiting SQL session.
 */
static void
park_native_startup_failure(int64 subscriptionId, int64 generation)
{
	StartTransactionCommand();
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());
	if (SPI_execute(psprintf(
			"SELECT lake_replication.park_native_startup_failure(%lld,%lld)",
			(long long) subscriptionId, (long long) generation), false, 0) != SPI_OK_SELECT)
		elog(ERROR, "lake_replication: could not record native startup failure");
	SPI_finish();
	PopActiveSnapshot();
	CommitTransactionCommand();
}

/* Give only this supervisor a bounded record on stdin. Write before fork
 * so no backend blocks if exec fails. Linux pipes hold at least PIPE_BUF. */
static int
native_login_pipe(int64 subscription, int64 generation)
{
    int ends[2];
    char record[4096];
    char *user;
    char *password;
    size_t length;
    ssize_t written;

    if (SPI_execute(psprintf(
            "SELECT w.rolname,c.login_password FROM lake_replication.native_registration r "
            "JOIN lake_replication.native_worker_credentials c USING (worker_oid) "
            "JOIN pg_catalog.pg_roles w ON w.oid=r.worker_oid AND w.rolname=c.worker_name "
            "WHERE r.subscription_id=%lld AND r.generation=%lld AND r.running "
            "AND c.administrator=r.operator_oid "
            "AND lake_replication.native_login_authorized(r.operator_oid,r.worker_oid)",
            (long long) subscription, (long long) generation), true, 1) != SPI_OK_SELECT ||
        SPI_processed != 1)
        elog(ERROR, "lake_replication: SQL-managed worker login unavailable");
    user = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
    password = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2);
    if (user == NULL || password == NULL || !*user || !*password ||
        (length = strlen(user) + strlen(password) + 2) > sizeof(record))
        elog(ERROR, "lake_replication: invalid worker login record");
    if (pipe(ends) != 0)
        elog(ERROR, "lake_replication: cannot create worker login pipe: %m");
    memcpy(record, user, strlen(user) + 1);
    memcpy(record + strlen(user) + 1, password, strlen(password) + 1);
    explicit_bzero(password, strlen(password));
    do {
        written = write(ends[1], record, length);
    } while (written < 0 && errno == EINTR);
    explicit_bzero(record, sizeof(record));
    close(ends[1]);
    if (written != (ssize_t) length)
    {
        close(ends[0]);
        elog(ERROR, "lake_replication: could not deliver SQL-managed worker login");
    }
    return ends[0];
}

void
lake_replication_worker_main(Datum main_arg)
{
	int64		subscriptionId = DatumGetInt64(main_arg);
	char		dbname[BGW_EXTRALEN];
	char	   *slotName = NULL;
	char	   *publicationName = NULL;
	char	   *sourceDatabase = NULL;
	char	   *destinationDatabase = NULL;
	char	   *sourceAddress = NULL;
	char	   *destinationAddress = NULL;
	char	   *destinationSchema = NULL;
	char	   *credentialFile = NULL;
	char	   *publicationMode = NULL;
	int64		configGeneration = 0;
	bool		createSlot = true;
	char	  **envp;
	char	   *supervisorPath;
	char	   *supervisorArgv[2];
	char	   *supervisorLog;
	char	   *logDirectory;
	int			logFd;
	int			fd;
    bool sqlLogin = false;
    int loginFd = -1;

    pqsignal(SIGTERM, LauncherWorkerSigterm);
    pqsignal(SIGCHLD, LauncherWorkerSigchld);
    BackgroundWorkerUnblockSignals();

	memcpy(dbname, MyBgworkerEntry->bgw_extra, BGW_EXTRALEN);
	dbname[BGW_EXTRALEN - 1] = '\0';

	BackgroundWorkerInitializeConnection(dbname, NULL, 0);

	StartTransactionCommand();
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());

	if (SPI_execute(psprintf(
			"SELECT slot_name, publication_name, source_database, "
			"destination_database, source_address, destination_address, "
			"destination_schema, credential_file, config_generation, create_slot, "
			"coalesce(to_jsonb(config)->>'publication_mode', 'journaled'), "
            "coalesce((to_jsonb(config)->>'native_sql_login')::boolean,false) "
			"FROM lake_replication.worker_launch_config config "
			"WHERE subscription_id = %lld AND desired_state='running' "
            "AND to_jsonb(config)->>'native_failure' IS NULL "
            "AND lake_replication.worker_binding_matches(subscription_id)", (long long) subscriptionId),
			true, 1) == SPI_OK_SELECT && SPI_processed == 1)
	{
		publicationMode = MemoryContextStrdup(TopMemoryContext,
			SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 11));
		/* Copied into TopMemoryContext: SPI_finish() below frees SPI's own context. */
		slotName = MemoryContextStrdup(TopMemoryContext,
			SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1));
		publicationName = MemoryContextStrdup(TopMemoryContext,
			SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2));
		sourceDatabase = MemoryContextStrdup(TopMemoryContext,
			SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 3));
		destinationDatabase = MemoryContextStrdup(TopMemoryContext,
			SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 4));
		sourceAddress = MemoryContextStrdup(TopMemoryContext,
			SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 5));
		destinationAddress = MemoryContextStrdup(TopMemoryContext,
			SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 6));
		destinationSchema = MemoryContextStrdup(TopMemoryContext,
			SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 7));
		{
			char	   *storedCredentialFile = SPI_getvalue(
				SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 8);

			if (storedCredentialFile != NULL)
				credentialFile = MemoryContextStrdup(TopMemoryContext,
											 storedCredentialFile);
		}
		{
			bool		isnull;

			configGeneration = DatumGetInt64(SPI_getbinval(
				SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 9, &isnull));
			if (isnull)
				configGeneration = 0;
		}
		{
			bool		isnull;

			createSlot = DatumGetBool(SPI_getbinval(
				SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 10, &isnull));
			if (isnull)
				createSlot = true;
            sqlLogin = DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 12, &isnull));
            if (sqlLogin && (credentialFile != NULL || strcmp(publicationMode, "native") != 0))
                elog(ERROR, "lake_replication: invalid SQL-managed login configuration");
		}
	}

	SPI_finish();
	PopActiveSnapshot();
	CommitTransactionCommand();

	if (slotName == NULL || configGeneration <= 0)
	{
		/*
		 * proc_exit(0), deliberately, not 1 -- see the fork/waitpid block
		 * below for why this bgworker must never report a non-zero exit
		 * to Postgres for an ordinary, expected condition.
		 */
		elog(WARNING, "lake_replication worker: no launch configuration "
			 "for subscription_id=%lld; exiting", (long long) subscriptionId);
		proc_exit(0);
	}
	if (strcmp(publicationMode, "native") == 0)
	{
		PG_TRY();
		{
			bool provision;

			StartTransactionCommand();
			SPI_connect();
			PushActiveSnapshot(GetTransactionSnapshot());
            if (sqlLogin)
                loginFd = native_login_pipe(subscriptionId, configGeneration);
			if (SPI_execute(psprintf(
					"UPDATE lake_replication.native_registration SET slot_state='provisioning' "
					"WHERE subscription_id=%lld AND generation=%lld AND running AND slot_state='pending' "
					"AND NOT pg_is_in_recovery() "
					"AND timeline=(pg_control_checkpoint()).timeline_id "
					"AND system_identifier=(pg_control_system()).system_identifier::numeric "
					"AND database_oid=(SELECT oid FROM pg_database WHERE datname=current_database()) "
					"AND NOT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name=%s)",
					(long long) subscriptionId, (long long) configGeneration,
					quote_literal_cstr(slotName)), false, 0) != SPI_OK_UPDATE)
				elog(ERROR, "lake_replication: could not reserve native slot provisioning");
			provision = SPI_processed == 1;
			SPI_finish();
			PopActiveSnapshot();
			CommitTransactionCommand();

			if (provision)
			{
				/* Logical slot creation cannot share a transaction with catalog writes. */
				StartTransactionCommand();
				SPI_connect();
				PushActiveSnapshot(GetTransactionSnapshot());
				if (SPI_execute(psprintf(
						"SELECT pg_create_logical_replication_slot(%s,'pgoutput')",
						quote_literal_cstr(slotName)), false, 0) != SPI_OK_SELECT || SPI_processed != 1)
					elog(ERROR, "lake_replication: could not create native logical slot");
				SPI_finish();
				PopActiveSnapshot();
				CommitTransactionCommand();

				StartTransactionCommand();
				SPI_connect();
				PushActiveSnapshot(GetTransactionSnapshot());
				if (SPI_execute(psprintf(
						"UPDATE lake_replication.native_registration SET slot_state='ready' "
						"WHERE subscription_id=%lld AND slot_state='provisioning'",
						(long long) subscriptionId), false, 0) != SPI_OK_UPDATE || SPI_processed != 1)
					elog(ERROR, "lake_replication: could not confirm native slot provisioning");
				SPI_finish();
				PopActiveSnapshot();
				CommitTransactionCommand();
			}
		}
		PG_CATCH();
		{
			EmitErrorReport();
			FlushErrorState();
			AbortCurrentTransaction();
			if (!LauncherWorkerTerminated)
				park_native_startup_failure(subscriptionId, configGeneration);
			proc_exit(0);
		}
		PG_END_TRY();
	}
	if (!sqlLogin && credentialFile == NULL && CredentialFile != NULL && CredentialFile[0] != '\0')
		credentialFile = CredentialFile;

	envp = build_worker_env(subscriptionId, slotName, publicationName,
							sourceDatabase, destinationDatabase, sourceAddress,
							destinationAddress, destinationSchema, credentialFile,
							configGeneration, createSlot, publicationMode, sqlLogin);
	supervisorPath = pstrdup(WORKER_BIN_DIR "/lake-replication-supervisor");
	supervisorArgv[0] = supervisorPath;
	supervisorArgv[1] = NULL;
	logDirectory = LogDirectory[0] == '\0'
		? psprintf("%s/lake_replication_logs", DataDir) : LogDirectory;
	if (LogDirectory[0] == '\0' && mkdir(logDirectory, 0700) < 0 && errno != EEXIST)
	{
		elog(WARNING, "lake_replication: could not create private log directory: %m");
		if (strcmp(publicationMode, "native") == 0)
			park_native_startup_failure(subscriptionId, configGeneration);
		proc_exit(0);
	}
	supervisorLog = psprintf("lake_replication_db%u_%lld_supervisor.log",
							 MyDatabaseId, (long long) subscriptionId);
	logFd = lake_open_private_log(logDirectory, supervisorLog);
	if (logFd < 0)
	{
		elog(WARNING, "lake_replication: could not safely open worker log in %s: %m; "
			 "use a PostgreSQL-owned directory with mode 0700 and regular logs with mode 0600",
			 logDirectory);
		if (strcmp(publicationMode, "native") == 0)
			park_native_startup_failure(subscriptionId, configGeneration);
		proc_exit(0);
	}

	/*
	 * Fork a child to exec the real supervisor binary into, rather than
	 * execve()-ing it directly into this bgworker process, and always
	 * report a clean exit(0) to Postgres ourselves afterward no matter
	 * what the child actually did. This is not optional hygiene: exec()
	 * would make the supervisor binary's own raw exit status become this
	 * background worker's exit status as far as the postmaster is
	 * concerned, and PostgreSQL treats ANY non-zero (or signaled) bgworker
	 * exit as a potential shared-memory-corrupting crash -- the same
	 * response as a real segfault: it terminates every other backend and
	 * reinitializes shared memory. lake-replication-supervisor calls
	 * `std::process::exit(1)` on perfectly ordinary conditions (e.g. losing
	 * a duplicate-supervisor race after its predecessor was killed -- see
	 * Milestone 13's fencing), so exec()-ing it directly was observed to
	 * take down the entire cluster on a single killed worker, not just
	 * that one subscription. The launcher, not Postgres's own
	 * bgw_restart_time, is what decides whether and when to start a
	 * replacement after this process exits -- see the liveness check in
	 * lake_replication_launcher_main -- which is also why the
	 * supervisor's own dynamic registration uses BGW_NEVER_RESTART: letting
	 * Postgres additionally restart based on exit status would be redundant
	 * with, and could race, the launcher's own decision.
	 */
	{
        pid_t child;

        /* Reap orphaned Rust descendants instead of passing them to PID 1. */
        if (prctl(PR_SET_CHILD_SUBREAPER, 1) < 0)
        {
            elog(WARNING, "lake_replication: could not become a child subreaper: %m");
            proc_exit(0);
        }
        if (LauncherWorkerTerminated)
            proc_exit(0);
        child = fork();
        if (child != 0 && loginFd >= 0)
            close(loginFd);
		if (child != 0)
			close(logFd);

		if (child < 0)
		{
			elog(WARNING, "lake_replication worker: fork failed: %m");
			proc_exit(0);
		}

		if (child == 0)
		{
			setpgid(0, 0);
			/*
			 * Between fork() and execve() only async-signal-safe calls are
			 * allowed -- no more SPI, no more elog.
			 */
            if (loginFd >= 0 && dup2(loginFd, STDIN_FILENO) < 0)
                _exit(127);
			if (dup2(logFd, STDOUT_FILENO) < 0 || dup2(logFd, STDERR_FILENO) < 0)
				_exit(127);
			if (logFd > STDERR_FILENO)
				close(logFd);
			for (fd = 3; fd < 256; fd++)
				close(fd);

			execve(supervisorPath, supervisorArgv, envp);
			_exit(127);
		}

		{
            int status;

            setpgid(child, child);
            LauncherSupervisorPid = child;
            before_shmem_exit(LauncherStopSupervisor, (Datum) 0);
            if (LauncherWaitSupervisor(child, &status, 0) < 0)
				elog(WARNING, "lake_replication worker: waitpid failed: %m");
			else if (WIFSIGNALED(status))
				elog(WARNING, "lake_replication worker: supervisor for "
					 "subscription_id=%lld terminated by signal %d",
					 (long long) subscriptionId, WTERMSIG(status));
			else if (WIFEXITED(status) && WEXITSTATUS(status) != 0)
			{
				elog(WARNING, "lake_replication worker: supervisor for "
					 "subscription_id=%lld exited with status %d",
					 (long long) subscriptionId, WEXITSTATUS(status));
				if (!LauncherWorkerTerminated && strcmp(publicationMode, "native") == 0)
					park_native_startup_failure(subscriptionId, configGeneration);
			}
		}
	}

	proc_exit(0);
}

#define SPILL_CLEANUP_ARG_COUNT 16
#define SPILL_CLEANUP_POLL_MS 1000
#define SPILL_CLEANUP_TIMEOUT_MS 30000

enum
{
	SPILL_CLEANUP_SUBSCRIPTION_ARG = 4,
	SPILL_CLEANUP_STREAM_ARG,
	SPILL_CLEANUP_GENERATION_ARG
};

typedef struct SpillCleanupWorker
{
	BackgroundWorkerHandle *handle;
	TimestampTz nextPoll;
} SpillCleanupWorker;

/* The launcher also runs during upgrades. Require provider-controlled
 * helpers even when a different role owns the extension. Keep DROP EXTENSION
 * from replacing the validated names before the caller dispatches them. */
static bool
spill_cleanup_installed(void)
{
	Oid			extensionOid = get_extension_oid("lake_replication", true);
	Oid			argTypes[1] = {OIDOID};
	Datum		args[1] = {ObjectIdGetDatum(extensionOid)};
	bool		isnull;

	if (!OidIsValid(extensionOid) ||
		!ConditionalLockDatabaseObject(ExtensionRelationId, extensionOid, 0, AccessShareLock) ||
		get_extension_oid("lake_replication", true) != extensionOid)
		return false;

	if (SPI_execute_with_args(
			"SELECT count(DISTINCT p.oid)=3 FROM pg_catalog.pg_depend d "
			"JOIN pg_catalog.pg_proc p ON p.oid=d.objid "
			"JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace "
			"JOIN pg_catalog.pg_roles schema_owner ON schema_owner.oid=n.nspowner AND schema_owner.rolsuper "
			"JOIN pg_catalog.pg_roles helper_owner ON helper_owner.oid=p.proowner AND helper_owner.rolsuper "
			"WHERE d.refclassid='pg_catalog.pg_extension'::pg_catalog.regclass "
			"AND d.refobjid=$1 AND d.refobjsubid=0 AND d.deptype='e' "
			"AND d.classid='pg_catalog.pg_proc'::pg_catalog.regclass AND d.objsubid=0 "
			"AND n.nspname='lake_replication' AND p.prokind='f' AND p.oid IN ("
			"pg_catalog.to_regprocedure('lake_replication.native_spill_cleanup_pending()'),"
			"pg_catalog.to_regprocedure('lake_replication.next_native_spill_cleanup()'),"
			"pg_catalog.to_regprocedure('lake_replication.finish_native_spill_cleanup(pg_catalog.int8,pg_catalog.int8,pg_catalog.uuid)'))",
			1, argTypes, args, NULL, true, 1) != SPI_OK_SELECT || SPI_processed != 1)
		return false;
	return DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull)) && !isnull;
}

void
lake_replication_spill_cleanup_main(Datum main_arg)
{
	LOCKTAG		tag;
	char	   *argv[SPILL_CLEANUP_ARG_COUNT + 3] = {
		WORKER_BIN_DIR "/lake-replication-supervisor", "--reclaim-dropped-spill"
	};
	char	   *envp[] = {NULL};

	pqsignal(SIGTERM, LauncherWorkerSigterm);
	pqsignal(SIGCHLD, LauncherWorkerSigchld);
	BackgroundWorkerUnblockSignals();
	BackgroundWorkerInitializeConnectionByOid(DatumGetObjectId(main_arg), InvalidOid, 0);

	if (RecoveryInProgress() || LauncherWorkerTerminated)
		proc_exit(0);

	StartTransactionCommand();

	/* A replacement launcher may have lost the handle to an earlier worker.
	 * The fourth key distinguishes this lock from the SQL advisory locks. */
	SET_LOCKTAG_ADVISORY(tag, MyDatabaseId, 0x4c524550U, 85, 3);
	if (LockAcquire(&tag, ExclusiveLock, false, true) == LOCKACQUIRE_NOT_AVAIL)
		proc_exit(0);

	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());
	SPI_execute("SET LOCAL lock_timeout = '1s'", false, 0);

	if (!spill_cleanup_installed())
		proc_exit(0);

	/* Hold the authorization and the selected row lock through physical
	 * reclamation. A failed command still commits the retry timestamp. */
	if (SPI_execute("SELECT * FROM lake_replication.next_native_spill_cleanup()",
					false, 0) != SPI_OK_SELECT || SPI_processed > 1 ||
		SPI_tuptable == NULL ||
		SPI_tuptable->tupdesc->natts != SPILL_CLEANUP_ARG_COUNT)
		elog(ERROR, "lake_replication: invalid dropped spill cleanup result");
	if (SPI_processed == 1)
	{
		TupleDesc	desc = SPI_tuptable->tupdesc;
		HeapTuple	tuple = SPI_tuptable->vals[0];
		pid_t		parent = getpid();
		pid_t		child;
		long		maxFd = sysconf(_SC_OPEN_MAX);
		int			i;

		for (i = 0; i < SPILL_CLEANUP_ARG_COUNT; i++)
		{
			if (TupleDescAttr(desc, i)->atttypid != TEXTOID)
				elog(ERROR, "lake_replication: invalid dropped spill cleanup column type");
			argv[i + 2] = SPI_getvalue(tuple, desc, i + 1);
			if (argv[i + 2] == NULL)
			{
				if (i != SPILL_CLEANUP_ARG_COUNT - 1)
					elog(ERROR, "lake_replication: missing dropped spill cleanup argument");
				argv[i + 2] = "";
			}
		}

		if (LauncherWorkerTerminated)
			proc_exit(0);
		child = fork();
		if (child == 0)
		{
			/* An abrupt wrapper exit must not leave filesystem writes
			 * running after PostgreSQL releases the authorization lock. */
			if (setpgid(0, 0) < 0 ||
				prctl(PR_SET_PDEATHSIG, SIGKILL) < 0 || getppid() != parent)
				_exit(127);
#ifdef SYS_close_range
			if (syscall(SYS_close_range, 3, ~0U, 0) != 0)
#endif
			{
				int fd;

				for (fd = 3; fd < (maxFd > 0 ? maxFd : 65536); fd++)
					close(fd);
			}
			execve(argv[0], argv, envp);
			_exit(127);
		}
		if (child < 0)
			elog(WARNING, "lake_replication: could not fork dropped spill cleanup command: %m");
		else
		{
			int		status;
			pid_t	waited;

			setpgid(child, child);
			LauncherSupervisorPid = child;
			before_shmem_exit(LauncherStopSupervisor, (Datum) 0);
			waited = LauncherWaitSupervisor(child, &status,
					TimestampTzPlusMilliseconds(GetCurrentTimestamp(), SPILL_CLEANUP_TIMEOUT_MS));
			if (waited == 0)
			{
				LauncherStopSupervisor(0, (Datum) 0);
				elog(WARNING, "lake_replication: dropped spill cleanup command timed out for subscription_id=%s",
					 argv[SPILL_CLEANUP_SUBSCRIPTION_ARG]);
			}
			else if (waited < 0)
				elog(WARNING, "lake_replication: dropped spill cleanup waitpid failed: %m");
			else
			{
				LauncherSupervisorPid = 0;
				if (WIFEXITED(status) && WEXITSTATUS(status) == 0 &&
					!LauncherWorkerTerminated)
				{
					Oid		argTypes[3] = {TEXTOID, TEXTOID, TEXTOID};
					Datum	args[3] = {
						CStringGetTextDatum(argv[SPILL_CLEANUP_SUBSCRIPTION_ARG]),
						CStringGetTextDatum(argv[SPILL_CLEANUP_GENERATION_ARG]),
						CStringGetTextDatum(argv[SPILL_CLEANUP_STREAM_ARG])
					};
					bool	isnull;

					if (SPI_execute_with_args(
							"SELECT lake_replication.finish_native_spill_cleanup("
							"$1::pg_catalog.int8, $2::pg_catalog.int8, $3::pg_catalog.uuid)",
							3, argTypes, args, NULL, false, 0) != SPI_OK_SELECT ||
						SPI_processed != 1)
						elog(ERROR, "lake_replication: could not finish dropped spill cleanup");
					if (!DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0],
													SPI_tuptable->tupdesc, 1, &isnull)) || isnull)
						elog(WARNING, "lake_replication: dropped spill cleanup could not finalize subscription_id=%s",
							 argv[SPILL_CLEANUP_SUBSCRIPTION_ARG]);
				}
				else if (WIFSIGNALED(status) || (WIFEXITED(status) && WEXITSTATUS(status) == 127))
					elog(WARNING, "lake_replication: dropped spill cleanup command failed for subscription_id=%s",
						 argv[SPILL_CLEANUP_SUBSCRIPTION_ARG]);
			}
		}
	}

	SPI_finish();
	PopActiveSnapshot();
	CommitTransactionCommand();
	proc_exit(0);
}

static void
poll_spill_cleanup(SpillCleanupWorker *cleanup)
{
	TimestampTz now = GetCurrentTimestamp();
	bool		pending = false;
	bool		isnull;
	BackgroundWorker worker = {0};
	BackgroundWorkerHandle *handle;
	MemoryContext oldContext;
	bool		registered;

	if (cleanup->handle != NULL)
	{
		pid_t pid;

		if (GetBackgroundWorkerPid(cleanup->handle, &pid) != BGWH_STOPPED)
			return;
		pfree(cleanup->handle);
		cleanup->handle = NULL;
	}
	if (now < cleanup->nextPoll || RecoveryInProgress() || LauncherGotSigterm)
		return;
	cleanup->nextPoll = TimestampTzPlusMilliseconds(now, SPILL_CLEANUP_POLL_MS);

	StartTransactionCommand();
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());
	/* Keep a concurrent cleanup-schema change from holding up launch scans. */
	SPI_execute("SET LOCAL lock_timeout = '50ms'", false, 0);
	if (spill_cleanup_installed())
	{
		if (SPI_execute("SELECT lake_replication.native_spill_cleanup_pending()",
						true, 1) == SPI_OK_SELECT && SPI_processed == 1)
			pending = DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0],
											   SPI_tuptable->tupdesc, 1, &isnull)) && !isnull;
	}
	SPI_finish();
	PopActiveSnapshot();
	CommitTransactionCommand();

	if (!pending)
		return;

	strlcpy(worker.bgw_name, "lake_replication dropped spill cleanup", BGW_MAXLEN);
	strlcpy(worker.bgw_type, "lake_replication dropped spill cleanup", BGW_MAXLEN);
	worker.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
	worker.bgw_start_time = BgWorkerStart_RecoveryFinished;
	worker.bgw_restart_time = BGW_NEVER_RESTART;
	strlcpy(worker.bgw_library_name, "lake_replication", BGW_MAXLEN);
	strlcpy(worker.bgw_function_name, "lake_replication_spill_cleanup_main", BGW_MAXLEN);
	worker.bgw_main_arg = ObjectIdGetDatum(MyDatabaseId);

	oldContext = MemoryContextSwitchTo(LauncherHandleContext);
	registered = RegisterDynamicBackgroundWorker(&worker, &handle);
	MemoryContextSwitchTo(oldContext);
	if (registered)
		cleanup->handle = handle;
}

/*
 * lake_replication_launcher_main is the per-database, long-lived
 * pg_extension_base worker that owns every dynamic subscription supervisor
 * this extension starts. It is the only thing in this extension that ever
 * calls RegisterDynamicBackgroundWorker or TerminateBackgroundWorker --
 * see the TrackedWorker comment for why that has to be true: a
 * BackgroundWorkerHandle is only valid inside the backend that obtained
 * it, so managing a worker across the CREATE SUBSCRIPTION session that
 * started it and a much later, entirely different DROP SUBSCRIPTION
 * session requires exactly one process that outlives both and remembers
 * every handle for as long as it might need to stop one.
 *
 * Each cycle: read every row of worker_launch_config in the configured
 * database, start a fresh supervisor for any row not yet tracked with
 * desired_state = 'running', and TerminateBackgroundWorker anything
 * tracked whose row is now gone or has desired_state = 'stopped'. Sleeps
 * for lake_replication.launcher_naptime_ms between cycles.
 */
void
lake_replication_launcher_main(Datum main_arg)
{
	HASHCTL		hashCtl;
	HTAB	   *tracked;
	SpillCleanupWorker *spillCleanup;
    HASH_SEQ_STATUS cleanupScan;
    TrackedWorker *cleanupEntry;

	pqsignal(SIGTERM, LauncherSigtermHandler);
	BackgroundWorkerUnblockSignals();

	if (LauncherDatabaseName == NULL || LauncherDatabaseName[0] == '\0')
	{
		ereport(LOG,
				(errmsg("lake_replication launcher: "
						"lake_replication.database_name is not set; "
						"exiting without managing any workers")));
		proc_exit(0);
	}

	/* pg_extension_base has already connected this worker to its database. */

	memset(&hashCtl, 0, sizeof(hashCtl));
	hashCtl.keysize = sizeof(int64);
	hashCtl.entrysize = sizeof(TrackedWorker);
	tracked = hash_create("lake_replication tracked workers", 64,
						  &hashCtl, HASH_ELEM | HASH_BLOBS);
    LauncherHandleContext = AllocSetContextCreate(TopMemoryContext,
        "lake_replication worker handles", ALLOCSET_DEFAULT_SIZES);
	spillCleanup = MemoryContextAllocZero(LauncherHandleContext, sizeof(*spillCleanup));


	ereport(LOG,
			(errmsg("lake_replication launcher: watching database \"%s\"",
					LauncherDatabaseName)));

	while (!LauncherGotSigterm)
	{
		PG_TRY();
		{
			HASH_SEQ_STATUS seqStatus;
			TrackedWorker *entry;
			int			ret;
			uint64		row;

			/* Reset the seen marker; anything still false after this cycle's
			 * scan below no longer has a worker_launch_config row at all. */
			hash_seq_init(&seqStatus, tracked);
			while ((entry = (TrackedWorker *) hash_seq_search(&seqStatus)) != NULL)
				entry->seenThisCycle = false;

			StartTransactionCommand();
			SPI_connect();
			PushActiveSnapshot(GetTransactionSnapshot());

            /*
             * Admission also checks grants on the worker path. Persist a
             * stop when this launcher observes revocation. Skip busy rows
             * until the next poll and commit before waiting for child exit.
             * Journal-only development schemas lack native_sql_login.
             */
            if (get_attnum(get_relname_relid("worker_launch_config",
                                             get_namespace_oid("lake_replication", false)),
                           "native_sql_login") != InvalidAttrNumber)
            {
                ret = SPI_execute(
                    "WITH revoked AS MATERIALIZED ("
                    " SELECT l.subscription_id FROM lake_replication.service_status ss "
                    " JOIN lake_replication.worker_launch_config l USING (subscription_id) "
                    " JOIN lake_replication.native_registration n USING (subscription_id) "
                    " WHERE l.native_sql_login AND l.desired_state='running' "
                    " AND NOT lake_replication.native_login_authorized(n.operator_oid,n.worker_oid) "
                    " FOR UPDATE OF ss,l,n SKIP LOCKED) "
                    "UPDATE lake_replication.worker_launch_config l SET desired_state='stopped' "
                    "FROM revoked WHERE l.subscription_id=revoked.subscription_id "
                    "RETURNING l.subscription_id", false, 0);
                if (ret != SPI_OK_UPDATE_RETURNING)
                    elog(ERROR, "lake_replication: could not check native worker authorization");
                if (SPI_processed > 0)
                {
                    for (row = 0; row < SPI_processed; row++)
                        ereport(LOG, (errmsg("lake_replication launcher: stopping subscription_id=%s after administrator or worker authorization changed",
                                             SPI_getvalue(SPI_tuptable->vals[row], SPI_tuptable->tupdesc, 1))));
                    SPI_finish();
                    PopActiveSnapshot();
                    CommitTransactionCommand();
                    StartTransactionCommand();
                    SPI_connect();
                    PushActiveSnapshot(GetTransactionSnapshot());
                }
            }

            /* Fence copied bindings; unchanged errors do not produce tuple churn. */
            SPI_execute(
                "UPDATE lake_replication.subscriptions SET state='error', "
                "last_error='lake_replication: inherited destination binding requires an explicit rebuild' "
                "WHERE (state IS DISTINCT FROM 'error' OR last_error IS DISTINCT FROM "
                "'lake_replication: inherited destination binding requires an explicit rebuild') "
                "AND subscription_id IN (SELECT subscription_id "
                "FROM lake_replication.worker_launch_config "
                "WHERE NOT lake_replication.worker_binding_matches(subscription_id)); "
                "UPDATE lake_replication.worker_launch_config SET desired_state='stopped' "
                "WHERE NOT lake_replication.worker_binding_matches(subscription_id) AND desired_state <> 'stopped'",
                false, 0);

			ret = SPI_execute(
				"SELECT subscription_id, destination_database, desired_state, "
				"config_generation "
				"FROM lake_replication.worker_launch_config config "
                /* Older journal-only schemas have no native failure column. */
                "WHERE to_jsonb(config)->>'native_failure' IS NULL", true, 0);

			if (ret == SPI_OK_SELECT)
			{
				for (row = 0; row < SPI_processed; row++)
				{
					bool		isnull;
					int64		subscriptionId = DatumGetInt64(
						SPI_getbinval(SPI_tuptable->vals[row], SPI_tuptable->tupdesc,
									 1, &isnull));
					char	   *destinationDatabase = SPI_getvalue(
						SPI_tuptable->vals[row], SPI_tuptable->tupdesc, 2);
					char	   *desiredState = SPI_getvalue(
						SPI_tuptable->vals[row], SPI_tuptable->tupdesc, 3);
					int64		configGeneration = DatumGetInt64(
						SPI_getbinval(SPI_tuptable->vals[row], SPI_tuptable->tupdesc,
									 4, &isnull));
					bool		found;

					entry = (TrackedWorker *) hash_search(tracked, &subscriptionId,
														  HASH_FIND, &found);

					if (found)
					{
						pid_t		workerPid;
						BgwHandleStatus liveness = GetBackgroundWorkerPid(
							entry->handle, &workerPid);

						/*
						 * BGWH_STOPPED means the worker process is gone --
						 * either it crashed or (see
						 * lake_replication_worker_main) it always
						 * exits cleanly regardless, by design, precisely so
						 * that decision belongs to this launcher and not to
						 * Postgres's own bgw_restart_time. Forget the stale
						 * handle so the branch below registers a fresh one
						 * this same cycle if still wanted.
						 */
						if (liveness == BGWH_STOPPED)
						{
							pfree(entry->handle);
                        hash_search(tracked, &subscriptionId, HASH_REMOVE, NULL);
							found = false;
						}
						else if (entry->configGeneration != configGeneration)
						{
							TerminateBackgroundWorker(entry->handle);
                        WaitForBackgroundWorkerShutdown(entry->handle);
							pfree(entry->handle);
                        hash_search(tracked, &subscriptionId, HASH_REMOVE, NULL);
							ereport(LOG,
									(errmsg("lake_replication launcher: "
											"restarting supervisor for subscription_id=%lld "
											"after launch configuration changed",
											(long long) subscriptionId)));
							continue;
						}
					}

					if (strcmp(desiredState, "running") == 0)
					{
						if (found)
							entry->seenThisCycle = true;
						else
						{
							BackgroundWorker worker;
							BackgroundWorkerHandle *handle;
                            MemoryContext oldContext;
                            bool registered;

							memset(&worker, 0, sizeof(worker));
							snprintf(worker.bgw_name, BGW_MAXLEN,
									"lake_replication supervisor %lld",
									(long long) subscriptionId);
							snprintf(worker.bgw_type, BGW_MAXLEN,
									"lake_replication supervisor");
							worker.bgw_flags = BGWORKER_SHMEM_ACCESS |
								BGWORKER_BACKEND_DATABASE_CONNECTION;
							worker.bgw_start_time = BgWorkerStart_RecoveryFinished;

							/*
							 * Never Postgres's own restart: this launcher's
							 * own liveness check above is what restarts a
							 * dead supervisor, every launcher_naptime_ms --
							 * see the fork/waitpid comment in
							 * lake_replication_worker_main for why
							 * bgw_restart_time must not also be in play here.
							 */
							worker.bgw_restart_time = BGW_NEVER_RESTART;
							snprintf(worker.bgw_library_name, BGW_MAXLEN,
									"lake_replication");
							snprintf(worker.bgw_function_name, BGW_MAXLEN,
									"lake_replication_worker_main");
							worker.bgw_main_arg = Int64GetDatum(subscriptionId);
							strlcpy(worker.bgw_extra, destinationDatabase,
									BGW_EXTRALEN);
							worker.bgw_notify_pid = MyProcPid;


                            /* Outlive SPI_finish; independently measurable context. */
                            oldContext = MemoryContextSwitchTo(LauncherHandleContext);
                            registered = RegisterDynamicBackgroundWorker(&worker, &handle);
                            MemoryContextSwitchTo(oldContext);
                            if (registered)
							{
								entry = (TrackedWorker *) hash_search(
									tracked, &subscriptionId, HASH_ENTER, NULL);
								entry->subscriptionId = subscriptionId;
								entry->configGeneration = configGeneration;
								entry->handle = handle;
								entry->seenThisCycle = true;
								ereport(LOG,
										(errmsg("lake_replication launcher: "
												"started supervisor for "
												"subscription_id=%lld",
												(long long) subscriptionId)));
							}
							else
								ereport(WARNING,
										(errmsg("lake_replication launcher: "
												"no free background worker slot for "
												"subscription_id=%lld (max_worker_processes "
												"too low?)", (long long) subscriptionId)));
						}
					}
					else if (found)
					{
						TerminateBackgroundWorker(entry->handle);
                        WaitForBackgroundWorkerShutdown(entry->handle);
						pfree(entry->handle);
                        hash_search(tracked, &subscriptionId, HASH_REMOVE, NULL);
						ereport(LOG,
								(errmsg("lake_replication launcher: stopped "
										"supervisor for subscription_id=%lld "
										"(desired_state = stopped)",
										(long long) subscriptionId)));
					}
				}
			}

			SPI_finish();
			PopActiveSnapshot();
			CommitTransactionCommand();

			/* Sweep anything not seen this cycle: its row was dropped outright. */
			hash_seq_init(&seqStatus, tracked);
			while ((entry = (TrackedWorker *) hash_seq_search(&seqStatus)) != NULL)
			{
				if (!entry->seenThisCycle)
				{
					int64		subscriptionId = entry->subscriptionId;

					TerminateBackgroundWorker(entry->handle);
                        WaitForBackgroundWorkerShutdown(entry->handle);
					pfree(entry->handle);
                        hash_search(tracked, &subscriptionId, HASH_REMOVE, NULL);
					ereport(LOG,
							(errmsg("lake_replication launcher: stopped "
									"supervisor for subscription_id=%lld "
									"(worker_launch_config row is gone)",
									(long long) subscriptionId)));
				}
			}
			poll_spill_cleanup(spillCleanup);
		}
		PG_CATCH();
		{
			ErrorData  *edata;
			MemoryContext oldContext;

			/*
			 * The transaction abort below deletes its memory context, while
			 * FlushErrorState deletes ErrorContext.  Copy into the launcher's
			 * long-lived context before either operation so the diagnostic does
			 * not become a dangling pointer (and crash the postmaster when the
			 * extension schema has not been created yet).
			 */
			oldContext = MemoryContextSwitchTo(TopMemoryContext);
			edata = CopyErrorData();
			MemoryContextSwitchTo(oldContext);

			FlushErrorState();
			AbortCurrentTransaction();
			ereport(WARNING,
					(errmsg("lake_replication launcher: cycle failed: %s",
							edata->message)));
			FreeErrorData(edata);
		}
		PG_END_TRY();

		(void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
						 LauncherNaptimeMs, 0);
		ResetLatch(MyLatch);
	}

	if (spillCleanup->handle != NULL)
		TerminateBackgroundWorker(spillCleanup->handle);
	hash_seq_init(&cleanupScan, tracked);
	while ((cleanupEntry = (TrackedWorker *) hash_seq_search(&cleanupScan)) != NULL)
		TerminateBackgroundWorker(cleanupEntry->handle);
	hash_seq_init(&cleanupScan, tracked);
	while ((cleanupEntry = (TrackedWorker *) hash_seq_search(&cleanupScan)) != NULL)
		WaitForBackgroundWorkerShutdown(cleanupEntry->handle);
	if (spillCleanup->handle != NULL)
		WaitForBackgroundWorkerShutdown(spillCleanup->handle);
    MemoryContextDelete(LauncherHandleContext);
    hash_destroy(tracked);
	return; /* return restart policy to pg_extension_base */
}

/*
 * The source slot name lives in pending_cleanup; the reusable connection and
 * parsed authentication data live separately in source_connections. DROP
 * SUBSCRIPTION needs both because its parse node carries no conninfo.
 *
 * The original CREATE/ALTER statement may appear in the server log or
 * pg_stat_activity. Internal SPI calls use bound values, and the protected
 * source_connections stores the conninfo for cleanup plus parsed credentials
 * for worker reconnects. Must be called with SPI already connected.
 */
static void
record_source_connection(int64 subscriptionId, const char *conninfo,
					 const char *sourceUser, bool replace, bool delegated)
{
	PQconninfoOption *options;
	PQconninfoOption *option;
	char *errorMessage = NULL;
	char *password = NULL;
	Oid argtypes[4] = {INT8OID, TEXTOID, TEXTOID, TEXTOID};
	Datum values[4];
	char nulls[4] = {' ', ' ', ' ', ' '};
	int result;

	options = PQconninfoParse(conninfo, &errorMessage);
	if (options == NULL)
	{
		if (errorMessage != NULL)
			PQfreemem(errorMessage);
		ereport(ERROR, (errmsg("lake_replication: invalid source CONNECTION string")));
	}
	for (option = options; option->keyword != NULL; option++)
	{
		if (strcmp(option->keyword, "password") == 0 && option->val != NULL)
		{
			password = pstrdup(option->val);
			break;
		}
	}
	PQconninfoFree(options);
	values[0] = Int64GetDatum(subscriptionId);
	values[1] = CStringGetTextDatum(secure_source_conninfo(conninfo));
	values[2] = CStringGetTextDatum(sourceUser);
	values[3] = password == NULL ? (Datum) 0 : CStringGetTextDatum(password);
	if (password == NULL)
		nulls[3] = 'n';
    if (delegated)
    {
        PG_TRY();
        {
            NativeAdminAction = "store";
            result = SPI_execute_with_args(
                "SELECT lake_replication.store_delegated_native_source($1,$2,$3,$4)",
                4, argtypes, values, nulls, false, 1);
            if (result != SPI_OK_SELECT || SPI_processed != 1 || NativeAdminAction)
                elog(ERROR, "lake_replication: delegated source storage failed");
        }
        PG_FINALLY();
        {
            NativeAdminAction = NULL;
        }
        PG_END_TRY();
    }
    else if (replace)
	{
		result = SPI_execute_with_args(
			"UPDATE lake_replication.source_connections SET conninfo = $2, "
			"source_user = $3, source_password = $4 "
			"WHERE subscription_id = $1",
			4, argtypes, values, nulls, false, 0);
		if (result != SPI_OK_UPDATE ||
			SPI_processed != 1)
			ereport(ERROR, (errmsg("lake_replication: source credential row is unavailable")));
	}
	else
	{
		result = SPI_execute_with_args(
			"INSERT INTO lake_replication.source_connections "
			"(subscription_id, conninfo, source_user, source_password) "
			"VALUES ($1, $2, $3, $4)",
			4, argtypes, values, nulls, false, 0);
		if (result != SPI_OK_INSERT || SPI_processed != 1)
			ereport(ERROR, (errmsg("lake_replication: could not store source credentials")));
	}
	if (password != NULL)
	{
		MemSet(password, 0, strlen(password));
		pfree(password);
	}
}

static void
record_pending_cleanup(int64 subscriptionId, const char *slotName)
{
	Oid argtypes[2] = {INT8OID, TEXTOID};
	Datum values[2] = {Int64GetDatum(subscriptionId), CStringGetTextDatum(slotName)};

	if (SPI_execute_with_args(
		"INSERT INTO lake_replication.pending_cleanup "
		"(subscription_id, source_slot_name) VALUES ($1, $2)",
		2, argtypes, values, NULL, false, 0) != SPI_OK_INSERT ||
		SPI_processed != 1)
		ereport(ERROR, (errmsg("lake_replication: could not record source slot cleanup")));
}

/*
 * drop_source_slot looks up the pending_cleanup row for `subscriptionId`,
 * if any, reconnects to the source via dblink, and drops the slot for
 * real. Best-effort: a source that is unreachable, or that has already
 * lost the slot on its own (e.g. a Milestone-21-style invalidation), only
 * gets a WARNING here, never an ERROR that would abort the whole DROP
 * SUBSCRIPTION over a cleanup step that no longer matters.
 */
static void
drop_source_slot(int64 subscriptionId)
{
	char	   *conninfo = NULL;
	char	   *slotName = NULL;

	if (SPI_execute(psprintf(
			"SELECT c.conninfo, p.source_slot_name FROM "
			"lake_replication.pending_cleanup AS p "
			"JOIN lake_replication.source_connections AS c USING (subscription_id) "
			"WHERE p.subscription_id = %lld",
			(long long) subscriptionId), true, 1) == SPI_OK_SELECT
		&& SPI_processed == 1)
	{
		conninfo = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
		slotName = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2);
	}

	if (conninfo != NULL && slotName != NULL)
	{
		char	   *slotLiteral = quote_literal_cstr(slotName);
		char	   *innerQuery = psprintf(
			"DO $lake_replication_drop_slot$ BEGIN "
			"IF EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = %s) "
			"THEN PERFORM pg_drop_replication_slot(%s); END IF; "
			"END $lake_replication_drop_slot$",
			slotLiteral, slotLiteral);
		StringInfoData buf;
		Oid			argtypes[2] = {TEXTOID, TEXTOID};
		Datum		values[2];
		MemoryContext oldContext = CurrentMemoryContext;
		/* PG_TRY uses setjmp: preserve the success flag across a failed
		 * dblink call's longjmp instead of allowing an optimized stale value. */
		volatile bool dropped = false;
		int			attempt;

		initStringInfo(&buf);
		appendStringInfoString(&buf, "SELECT dblink_exec($1, $2)");
		values[1] = CStringGetTextDatum(innerQuery);

		/*
		 * The supervisor probes the service row with NOWAIT while receiving,
		 * so this transaction's uncommitted stop request makes it release
		 * the receiver/slot on its next poll (LAKE_SUPERVISOR_POLL_MS, see
		 * build_worker_env). Allow time for that release below;
		 * handle_drop_subscription does not wait for the supervisor process
		 * to actually exit before reaching here
		 * (see the comment there). pg_drop_replication_slot raises a real
		 * ERROR while the slot is still active, not a mere warning, so
		 * retrying needs a subtransaction (the standard PL/pgSQL-EXCEPTION-
		 * style pattern) to survive that ERROR without aborting the whole
		 * DROP SUBSCRIPTION statement.
		 */
		for (attempt = 0; attempt < 20 && !dropped; attempt++)
		{
			if (attempt > 0)
				pg_usleep(300000); /* 300ms; up to ~6s total */

			BeginInternalSubTransaction("lake_replication_drop_slot");
			PG_TRY();
			{
				/* Revalidate legacy stored connections too; never downgrade cleanup. */
				values[0] = CStringGetTextDatum(secure_source_conninfo(conninfo));
				SPI_execute_with_args(buf.data, 2, argtypes, values, NULL,
								  false, 0);
				ReleaseCurrentSubTransaction();
				dropped = true;
			}
			PG_CATCH();
			{
				RollbackAndReleaseCurrentSubTransaction();
				FlushErrorState();
			}
			PG_END_TRY();
			MemoryContextSwitchTo(oldContext);
		}

		if (!dropped)
			ereport(WARNING,
					(errmsg("lake_replication: could not drop "
							"source-side slot \"%s\" after retrying for ~6s; "
							"it is left behind", slotName)));
	}

	SPI_execute(psprintf(
		"DELETE FROM lake_replication.pending_cleanup "
		"WHERE subscription_id = %lld", (long long) subscriptionId), false, 0);
	SPI_execute(psprintf(
		"DELETE FROM lake_replication.source_connections "
		"WHERE subscription_id = %lld", (long long) subscriptionId), false, 0);
}

/*
 * discover_destination reads this same instance's own database name and
 * port. The destination is always loopback: the workers this hook spawns
 * run alongside this same PostgreSQL instance no matter where the source
 * is, so only the port needs discovering, not a routable address. Must be
 * called with SPI already connected.
 */
static void
discover_destination(char **outDatabase, char **outAddress)
{
	if (SPI_execute("SELECT current_database(), current_setting('port')",
					true, 1) != SPI_OK_SELECT || SPI_processed != 1)
		elog(ERROR, "lake_replication: could not determine "
					"current_database()/port");
	*outDatabase = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
	*outAddress = psprintf("127.0.0.1:%s",
						   SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2));
}

/*
 * record_worker_launch_config writes (or, for ALTER ... ENABLE,
 * overwrites) this subscription's non-secret launch configuration into
 * lake_replication.worker_launch_config with desired_state =
 * 'running'. This is the only thing that actually starts the supervisor:
 * the launcher background worker (lake_replication_launcher_main)
 * polls this table and reacts, typically within
 * lake_replication.launcher_naptime_ms. Must be called with SPI
 * already connected.
 */
static void
record_worker_launch_config(int64 subscriptionId, const char *slotName,
							const char *publicationName, const char *sourceDatabase,
							const char *destinationDatabase, const char *sourceAddress,
							const char *destinationAddress, const char *destinationSchema,
							const char *credentialFile, bool createSlot)
{
	char	   *credentialSql = credentialFile == NULL || credentialFile[0] == '\0'
		? pstrdup("NULL") : quote_literal_cstr(credentialFile);

	SPI_execute(psprintf(
		"INSERT INTO lake_replication.worker_launch_config "
		"(subscription_id, slot_name, publication_name, source_database, "
		"destination_database, source_address, destination_address, "
		"destination_schema, credential_file, create_slot, desired_state, "
        "origin_system_identifier, origin_database_oid) "
		"VALUES (%lld, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'running', "
        "lake_replication.destination_system_identifier(), "
        "(SELECT oid FROM pg_database WHERE datname=current_database())) "
		"ON CONFLICT (subscription_id) DO UPDATE SET "
		"slot_name = EXCLUDED.slot_name, "
		"publication_name = EXCLUDED.publication_name, "
		"source_database = EXCLUDED.source_database, "
		"destination_database = EXCLUDED.destination_database, "
		"source_address = EXCLUDED.source_address, "
		"destination_address = EXCLUDED.destination_address, "
		"destination_schema = EXCLUDED.destination_schema, "
		"credential_file = EXCLUDED.credential_file, "
		"create_slot = EXCLUDED.create_slot, "
		"config_generation = "
		"lake_replication.worker_launch_config.config_generation + 1, "
		"desired_state = 'running'",
		(long long) subscriptionId,
		quote_literal_cstr(slotName), quote_literal_cstr(publicationName),
		quote_literal_cstr(sourceDatabase), quote_literal_cstr(destinationDatabase),
		quote_literal_cstr(sourceAddress), quote_literal_cstr(destinationAddress),
		quote_literal_cstr(destinationSchema), credentialSql,
		createSlot ? "true" : "false"), false, 0);
}

static void
require_native_source_policy(const char *conninfo)
{
	LakeSourceTls policy;
	const char *error = lake_source_tls_policy(conninfo, &policy);
	bool supported = error == NULL && strcmp(policy.host, "127.0.0.1") == 0 &&
		strcmp(policy.mode, "disable") == 0;

	PQconninfoFree(policy.options);
	if (!supported)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("lake_replication: native mode requires TCP 127.0.0.1 with sslmode=disable")));
}

static void
handle_create_subscription(CreateSubscriptionStmt *stmt)
{
	StringInfoData buf;
	ListCell   *lc;
	char	   *pubname;
	char	   *systemIdentifier;
	char	   *databaseOid;
	char	   *timeline;
	char	   *sourceDatabase;
	char	   *destinationDatabase;
	char	   *sourceAddress;
	char	   *sourceUser;
	char	   *destinationAddress;
	char	   *destinationSchema;
	char	   *credentialFile;
	char	   *slotName;
	char	   *publicationMode;
	char	   *snapshotMode = NULL;
	char	   *schemaEvolution = NULL;
	char	   *nativeWorker;
	char	   *journalWorker;
	bool		resumableSnapshot = false;
	bool		additiveSchemaEvolution = false;
	bool		localSource = strcmp(stmt->conninfo, "lake_local") == 0;
	char	   *discovery;
	Oid			targetNamespace = InvalidOid;
	bool		createSlot;
	int64		subscriptionId;

    if (!native_operator())
    {
        RequireAuthorized("CREATE SUBSCRIPTION ... WITH (lake_target = 'iceberg')");
    }

	/* Do not silently accept core options that this worker path cannot honor. */
	foreach(lc, stmt->options)
	{
		DefElem *def = (DefElem *) lfirst(lc);

		if (strcmp(def->defname, "lake_snapshot_mode") == 0)
		{
			if (snapshotMode != NULL)
				ereport(ERROR,
						(errcode(ERRCODE_SYNTAX_ERROR),
						 errmsg("lake_replication: lake_snapshot_mode may be specified only once")));
			snapshotMode = defGetString(def);
			continue;
		}
		if (strcmp(def->defname, "lake_schema_evolution") == 0)
		{
			if (schemaEvolution != NULL)
				ereport(ERROR,
						(errcode(ERRCODE_SYNTAX_ERROR),
						 errmsg("lake_replication: lake_schema_evolution may be specified only once")));
			schemaEvolution = defGetString(def);
			continue;
		}
		if (strcmp(def->defname, "lake_target") != 0 &&
			strcmp(def->defname, "lake_publication_mode") != 0 &&
			strcmp(def->defname, "lake_native_worker") != 0 &&
			strcmp(def->defname, "lake_journal_worker") != 0 &&
			strcmp(def->defname, "lake_target_schema") != 0 &&
			strcmp(def->defname, "lake_credential_file") != 0 &&
			strcmp(def->defname, "create_slot") != 0 &&
			strcmp(def->defname, "slot_name") != 0)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("lake_replication: CREATE SUBSCRIPTION option \"%s\" is not supported for Iceberg subscriptions",
							def->defname),
					 errdetail("This path performs an initial copy after the creating transaction commits.")));
	}

	if (list_length(stmt->publication) != 1)
		ereport(ERROR,
				(errmsg("lake_replication: CREATE SUBSCRIPTION \"%s\" names "
						"%d publications, but this project's worker binaries only "
						"support exactly one (lake-replication-initial-sync matches "
						"a single publication name by equality; see initial_sync.rs)",
						stmt->subname, list_length(stmt->publication))));
	pubname = strVal(linitial(stmt->publication));
	publicationMode = get_string_option(stmt->options, "lake_publication_mode");
	if (publicationMode == NULL)
		publicationMode = "native";
	nativeWorker = get_string_option(stmt->options, "lake_native_worker");
	journalWorker = get_string_option(stmt->options, "lake_journal_worker");
	if (strcmp(publicationMode, "journaled") != 0 && strcmp(publicationMode, "native") != 0)
		elog(ERROR, "lake_replication: invalid publication mode");
    if (native_operator() && strcmp(publicationMode, "native") != 0)
    {
        RequireAuthorized("journaled subscription creation");
    }
	if (snapshotMode != NULL)
	{
		resumableSnapshot = strcmp(snapshotMode, "resumable") == 0;
		if (!resumableSnapshot && strcmp(snapshotMode, "bounded") != 0)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("lake_replication: lake_snapshot_mode must be 'bounded' or 'resumable'")));
		if (strcmp(publicationMode, "native") != 0)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("lake_replication: lake_snapshot_mode requires native publication mode")));

	}
	if (schemaEvolution != NULL)
	{
		additiveSchemaEvolution = strcmp(schemaEvolution, "additive") == 0;
		if (!additiveSchemaEvolution && strcmp(schemaEvolution, "strict") != 0)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("lake_replication: lake_schema_evolution must be 'strict' or 'additive'")));
		if (strcmp(publicationMode, "native") != 0)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("lake_replication: lake_schema_evolution requires native publication mode")));
	}
	if (strcmp(publicationMode, "native") == 0)
	{
		if (journalWorker != NULL)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("lake_replication: lake_journal_worker requires journaled publication mode")));
		if (nativeWorker == NULL || nativeWorker[0] == '\0' || strlen(nativeWorker) >= NAMEDATALEN)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("lake_replication: native mode requires a valid lake_native_worker login"),
					 errhint("Set lake_publication_mode = 'journaled' to use journaled publication.")));
		if (!localSource)
			require_native_source_policy(stmt->conninfo);
	}
	else if (nativeWorker != NULL)
		elog(ERROR, "lake_replication: lake_native_worker requires native publication mode");
	if (journalWorker != NULL && journalWorker[0] == '\0')
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("lake_replication: lake_journal_worker must name a login")));
	createSlot = get_bool_option(stmt->options, "create_slot", true);
	if (!createSlot && strcmp(publicationMode, "native") == 0)
		elog(ERROR, "lake_replication: native mode requires controller-owned slot creation");
	slotName = get_string_option(stmt->options, "slot_name");
	if (slotName == NULL)
		slotName = stmt->subname;
	if (pg_strcasecmp(slotName, "none") == 0)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lake_replication: slot_name = NONE is not supported for Iceberg subscriptions")));
	destinationSchema = get_string_option(stmt->options, "lake_target_schema");
	if (strcmp(publicationMode, "native") == 0 &&
		(destinationSchema == NULL || destinationSchema[0] == '\0'))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("lake_replication: native mode requires an explicit lake_target_schema")));
	if (destinationSchema == NULL)
		destinationSchema = "public";
	if (resumableSnapshot)
		targetNamespace = get_namespace_oid(destinationSchema, false);
	credentialFile = get_string_option(stmt->options, "lake_credential_file");
	if (credentialFile == NULL && (superuser() || strcmp(publicationMode, "native") != 0 || native_operator()))
		credentialFile = CredentialFile;
	require_absolute_credential_file(credentialFile);

	if (localSource && (superuser() || credentialFile || strcmp(publicationMode, "native") != 0))
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("lake_local requires a SQL-managed native subscription")));

	SPI_connect();
	discovery = localSource ? native_local_connection(nativeWorker) : stmt->conninfo;
	discover_source_identity(discovery, &systemIdentifier, &databaseOid,
							 &timeline, &sourceDatabase, &sourceAddress,
							 &sourceUser);
	if (localSource)
		explicit_bzero(discovery, strlen(discovery));
	discover_destination(&destinationDatabase, &destinationAddress);

	ereport(NOTICE,
			(errmsg("lake_replication: intercepted CREATE SUBSCRIPTION \"%s\" "
					"(publication=%s, source system_identifier=%s "
					"database_oid=%s timeline=%s); routing to "
					"lake_replication.create_subscription instead of native apply",
					stmt->subname, pubname,
					systemIdentifier, databaseOid, timeline)));

    if (!superuser() && strcmp(publicationMode, "native") == 0)
    {
        bool isnull;

        if ((credentialFile && !credentialFile[0]) || strlen(destinationSchema) >= NAMEDATALEN ||
            strcmp(sourceDatabase, destinationDatabase) != 0 ||
            strcmp(sourceAddress, destinationAddress) != 0)
            ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                            errmsg("native delegation requires a local source and provisioned credentials")));
        run_native_admin_action("create", psprintf(
            "SELECT lake_replication.register_delegated_native("
            "%s::name,%s::name,%s::name,%s::name,%s::name,%s::name,%s::text,%s::text,"
            "%s::numeric,%s::oid,%s::bigint,%s::text)",
            quote_literal_cstr(stmt->subname), quote_literal_cstr(slotName),
            quote_literal_cstr(pubname), quote_literal_cstr(nativeWorker),
            quote_literal_cstr(sourceUser), quote_literal_cstr(destinationSchema),
            credentialFile ? quote_literal_cstr(credentialFile) : "NULL", resumableSnapshot ? "'resumable'" : "'bounded'",
            quote_literal_cstr(systemIdentifier), quote_literal_cstr(databaseOid),
            quote_literal_cstr(timeline), quote_literal_cstr(sourceAddress)));
        subscriptionId = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0],
                                                      SPI_tuptable->tupdesc, 1, &isnull));
        if (isnull)
            elog(ERROR, "lake_replication: missing delegated native registration");
        if (additiveSchemaEvolution)
            run_native_admin_action("schema_evolution", psprintf(
                "SELECT lake_replication.select_native_additive_schema_evolution(%lld::bigint)",
                (long long) subscriptionId));
        if (localSource)
            run_native_admin_action("store", psprintf(
                "SELECT lake_replication.store_delegated_native_source(%lld::bigint,NULL,%s::text,NULL)",
                (long long) subscriptionId, quote_literal_cstr(sourceUser)));
        else
            record_source_connection(subscriptionId, stmt->conninfo, sourceUser, false, true);
        SPI_finish();
        return;
    }

	initStringInfo(&buf);
	appendStringInfo(&buf,
					 "SELECT lake_replication.create_subscription("
					 "%s::numeric, %s::oid, %s::bigint, "
					 "%s::name, %s::name, ARRAY[%s]::text[])",
					 systemIdentifier, databaseOid, timeline,
					 quote_literal_cstr(stmt->subname),
					 quote_literal_cstr(slotName),
					 quote_literal_cstr(pubname));
	if (SPI_execute(buf.data, true, 0) != SPI_OK_SELECT || SPI_processed != 1)
		elog(ERROR, "lake_replication: create_subscription call failed");
	{
		bool		isnull;

		subscriptionId = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0],
													 SPI_tuptable->tupdesc, 1,
													 &isnull));
	}

	record_pending_cleanup(subscriptionId, slotName);
	record_source_connection(subscriptionId, stmt->conninfo, sourceUser, false, false);
	record_worker_launch_config(subscriptionId, slotName, pubname, sourceDatabase,
								destinationDatabase, sourceAddress, destinationAddress,
								destinationSchema, credentialFile, createSlot);
	if (strcmp(publicationMode, "native") == 0)
	{
		int result = SPI_execute(psprintf(
			"SELECT lake_replication.reserve_native_subscription(%lld, %s::name)",
			(long long) subscriptionId, quote_literal_cstr(nativeWorker)), false, 0);
		if (result != SPI_OK_SELECT || SPI_processed != 1)
			elog(ERROR, "lake_replication: could not reserve native subscription");
		if (additiveSchemaEvolution &&
			(SPI_execute(psprintf(
				"UPDATE lake_replication.native_registration SET schema_evolution = 'additive' "
				"WHERE subscription_id = %lld",
				(long long) subscriptionId), false, 0) != SPI_OK_UPDATE ||
			 SPI_processed != 1))
			elog(ERROR, "lake_replication: could not register additive schema evolution");
		if (resumableSnapshot &&
			(SPI_execute(psprintf(
				"UPDATE lake_replication.native_registration SET snapshot_mode = 'resumable' "
				"WHERE subscription_id = %lld AND target_namespace = %u",
				(long long) subscriptionId, targetNamespace), false, 0) != SPI_OK_UPDATE ||
			 SPI_processed != 1))
			elog(ERROR, "lake_replication: could not register resumable snapshot with the selected target schema");
	}
	else if (journalWorker != NULL)
	{
		if (SPI_execute(psprintf(
				"UPDATE lake_replication.worker_launch_config "
				"SET journal_worker_oid = lake_replication.journal_worker_login_oid(%s) "
				"WHERE subscription_id = %lld",
				quote_literal_cstr(journalWorker), (long long) subscriptionId),
				false, 0) != SPI_OK_UPDATE || SPI_processed != 1)
			elog(ERROR, "lake_replication: could not bind journaled worker login");
	}

	ereport(NOTICE,
			(errmsg("lake_replication: recorded launch configuration for "
					"subscription_id=%lld; the launcher will start its supervisor "
					"within lake_replication.launcher_naptime_ms",
					(long long) subscriptionId)));

	SPI_finish();
}

/*
 * Scoped credential getters retain a SHARE lock until their transaction ends.
 * Publish the admin change only after securing the launch row, without waiting
 * for an idle credential reader. Call after the service fence whenever the
 * operation needs both rows. The JSON key check supports older SQL layouts.
 */
static void
lock_journal_launch_nowait(const char *subname, int64 subscriptionId)
{
	MemoryContext callerContext = CurrentMemoryContext;

	PG_TRY();
	{
		if (SPI_execute(psprintf(
				"SELECT 1 FROM lake_replication.worker_launch_config AS config "
				"WHERE subscription_id = %lld "
				"AND to_jsonb(config)->>'publication_mode' = 'journaled' "
				"AND to_jsonb(config) ? 'journal_worker_oid' "
				"FOR NO KEY UPDATE NOWAIT", (long long) subscriptionId),
				false, 1) != SPI_OK_SELECT)
			elog(ERROR, "lake_replication: could not lock journaled launch configuration");
	}
	PG_CATCH();
	{
		if (geterrcode() != ERRCODE_LOCK_NOT_AVAILABLE)
			PG_RE_THROW();

		MemoryContextSwitchTo(callerContext);
		FlushErrorState();
		ereport(ERROR,
				(errcode(ERRCODE_LOCK_NOT_AVAILABLE),
				 errmsg("lake_replication: launch configuration for journaled subscription \"%s\" is busy", subname),
				 errhint("End any open credential-read transaction or let the concurrent subscription operation finish, then retry.")));
	}
	PG_END_TRY();
}

static void
handle_drop_subscription(DropSubscriptionStmt *stmt, int64 subscriptionId,
						 ProcessUtilityContext context)
{
	StringInfoData buf;
	bool native = false;

    if (!native_operator())
    {
        RequireAuthorized("DROP SUBSCRIPTION");
    }

	ereport(NOTICE,
			(errmsg("lake_replication: intercepted DROP SUBSCRIPTION \"%s\"; "
					"tearing down lake_replication control-plane state instead of "
					"native apply", stmt->subname)));

	if (!ActiveSnapshotSet())
		PushActiveSnapshot(GetTransactionSnapshot());

	SPI_connect();

    if (delegated_native(subscriptionId))
    {
        PreventInTransactionBlock(context == PROCESS_UTILITY_TOPLEVEL, "DROP native lake subscription");
        run_native_admin_action("drop", psprintf(
            "SELECT lake_replication.manage_delegated_native(%lld::bigint)", (long long) subscriptionId));
        SPI_finish();
        PopActiveSnapshot();
        return;
    }

    /* An inherited copy cannot authorize deletion of the original source slot. */
    if (SPI_execute(psprintf(
            "SELECT 1 WHERE lake_replication.worker_binding_matches(%lld)",
            (long long) subscriptionId), true, 1) != SPI_OK_SELECT || SPI_processed != 1)
    {
        ereport(ERROR,
                (errmsg("lake_replication: inherited destination binding cannot authorize source slot cleanup")));
    }
	if (SPI_execute(psprintf(
			"SELECT coalesce(to_jsonb(config)->>'publication_mode', 'journaled') = 'native' "
			"FROM lake_replication.worker_launch_config config WHERE subscription_id=%lld",
			(long long) subscriptionId), true, 1) == SPI_OK_SELECT && SPI_processed == 1)
	{
		bool isnull;

		native = DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0],
											 SPI_tuptable->tupdesc, 1, &isnull));
	}
	if (native)
		PreventInTransactionBlock(context == PROCESS_UTILITY_TOPLEVEL, "DROP native lake subscription");


	/*
	 * Ask the running supervisor to stop cooperatively first (it polls
	 * desired_state and, on noticing 'stopped', calls
	 * report_service_stopped() and exits cleanly -- exit(0), no signal,
	 * which matters in a container where PostgreSQL runs as PID 1: a
	 * process that later dies BY SIGNAL there is reparented straight onto
	 * the postmaster, which can restart the entire cluster out of
	 * caution). Deleting the worker_launch_config row below is the
	 * authoritative stop signal, though, not this: the launcher
	 * (lake_replication_launcher_main) notices the row is gone
	 * within its own next cycle and calls TerminateBackgroundWorker
	 * regardless of whether the cooperative stop above finished in time.
	 * Unlike the old fork/exec design, this statement never waits for the
	 * worker process to actually exit -- the launcher does that
	 * asynchronously, which is also why this no longer needs
	 * PreventInTransactionBlock: there is no partial commit to protect.
	 */
	SPI_execute(psprintf("SELECT lake_replication.request_service_stop(%lld)",
						  (long long) subscriptionId), false, 0);
	lock_journal_launch_nowait(stmt->subname, subscriptionId);
	SPI_execute(psprintf(
		"DELETE FROM lake_replication.worker_launch_config "
		"WHERE subscription_id = %lld", (long long) subscriptionId), false, 0);

	if (native)
	{
		if (SPI_execute(psprintf("SELECT lake_replication.drop_native_slot(%lld)",
								 (long long) subscriptionId), false, 0) != SPI_OK_SELECT)
			elog(ERROR, "lake_replication: could not clean up native slot");
		SPI_execute(psprintf(
			"DELETE FROM lake_replication.pending_cleanup WHERE subscription_id=%lld; "
			"DELETE FROM lake_replication.source_connections WHERE subscription_id=%lld",
			(long long) subscriptionId, (long long) subscriptionId), false, 0);
	}
	else
		drop_source_slot(subscriptionId);

	initStringInfo(&buf);
	appendStringInfo(&buf,
					 "DELETE FROM lake_replication.changes WHERE transaction_id IN "
					 "  (SELECT transaction_id FROM lake_replication.transactions "
					 "    WHERE subscription_id = %lld);"
					 "DELETE FROM lake_replication.transactions WHERE subscription_id = %lld;"
					 "DELETE FROM lake_replication.batches WHERE subscription_id = %lld;"
					 "DELETE FROM lake_replication.initial_copies WHERE subscription_id = %lld;"
					 "DELETE FROM lake_replication.relations WHERE subscription_id = %lld;"
					 "DELETE FROM lake_replication.checkpoints WHERE subscription_id = %lld;"
					 "DELETE FROM lake_replication.subscriptions WHERE subscription_id = %lld",
					 (long long) subscriptionId, (long long) subscriptionId,
					 (long long) subscriptionId, (long long) subscriptionId,
					 (long long) subscriptionId, (long long) subscriptionId,
					 (long long) subscriptionId);
	if (SPI_execute(buf.data, false, 0) < 0)
		elog(ERROR, "lake_replication: failed to tear down subscription state");

	SPI_finish();
	PopActiveSnapshot();
}

/*
 * handle_enable_subscription restarts replication for a subscription that
 * was previously disabled: flips worker_launch_config.desired_state back
 * to 'running'. The launcher notices within its own next cycle and
 * registers a fresh supervisor -- a genuinely new OS process, since
 * ALTER ... DISABLE had the launcher TerminateBackgroundWorker the old
 * one, which permanently retires that registration (see
 * lake_replication_launcher_main). No dblink round trip and no
 * source rediscovery needed here any more: source_address and every other
 * value the supervisor needs were already recorded durably in
 * worker_launch_config at CREATE SUBSCRIPTION time. If initial sync did not
 * finish before DISABLE, the restarted supervisor retries it after ENABLE;
 * completed subscriptions only resume streaming. Nothing here depends on
 * the source being reachable at ALTER time.
 */
static void
handle_enable_subscription(const char *subname, int64 subscriptionId)
{
	lock_journal_launch_nowait(subname, subscriptionId);
	if (SPI_execute(psprintf(
			"UPDATE lake_replication.worker_launch_config "
			"SET config_generation = config_generation + CASE WHEN desired_state = 'stopped' THEN 1 ELSE 0 END, "
			"desired_state = 'running' WHERE subscription_id = %lld",
			(long long) subscriptionId), false, 0) != SPI_OK_UPDATE ||
		SPI_processed != 1)
		ereport(ERROR,
				(errmsg("lake_replication: cannot restart \"%s\": no "
						"recorded launch configuration for subscription_id=%lld "
						"(it predates this extension's worker_launch_config "
						"tracking)", subname, (long long) subscriptionId)));
}

static void
handle_credential_update(const char *subname, int64 subscriptionId,
						 const char *credentialFile, const char *journalWorker)
{
	StringInfoData query;

	initStringInfo(&query);
	appendStringInfoString(&query,
		"UPDATE lake_replication.worker_launch_config SET config_generation = config_generation + 1");
	if (credentialFile != NULL)
	{
		require_absolute_credential_file(credentialFile);
		appendStringInfo(&query, ", credential_file = %s", credentialFile[0] == '\0'
						 ? "NULL" : quote_literal_cstr(credentialFile));
	}
	if (journalWorker != NULL)
		appendStringInfo(&query, ", journal_worker_oid = lake_replication.journal_worker_login_oid(%s)",
						 quote_literal_cstr(journalWorker));
	appendStringInfo(&query, " WHERE subscription_id = %lld", (long long) subscriptionId);
	if (journalWorker != NULL)
		appendStringInfoString(&query, " AND publication_mode = 'journaled' AND desired_state = 'stopped'");

	/*
	 * A cooperative stop lets the current supervisor release its advisory
	 * lock and all connections before the launcher replaces its wrapper
	 * process.  Incrementing config_generation is the launcher's durable
	 * signal to start the replacement with freshly read credentials.
	 */
	SPI_execute(psprintf("SELECT lake_replication.request_service_stop(%lld)",
						  (long long) subscriptionId), false, 0);
	lock_journal_launch_nowait(subname, subscriptionId);
	if (SPI_execute(query.data, false, 0) != SPI_OK_UPDATE || SPI_processed != 1)
	{
		if (journalWorker != NULL)
			ereport(ERROR,
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("lake_replication: lake_journal_worker can only be changed on a stopped journaled subscription")));
		ereport(ERROR,
				(errmsg("lake_replication: cannot reload credentials for \"%s\": "
						"no recorded launch configuration for subscription_id=%lld",
						subname, (long long) subscriptionId)));
	}

	ereport(NOTICE,
			(errmsg("lake_replication: credential configuration for \"%s\" "
					"updated; a running supervisor will be restarted", subname)));
}

static void
handle_connection_update(const char *subname, int64 subscriptionId,
					 const char *conninfo)
{
	char *systemIdentifier;
	char *databaseOid;
	char *timeline;
	char *sourceDatabase;
	char *sourceAddress;
	char *sourceUser;
	bool native = false;

	if (SPI_execute(psprintf(
			"SELECT 1 FROM lake_replication.worker_launch_config config "
			"WHERE subscription_id=%lld AND to_jsonb(config)->>'publication_mode'='native'",
			(long long) subscriptionId), true, 1) != SPI_OK_SELECT)
		elog(ERROR, "lake_replication: could not read the subscription mode");
	native = SPI_processed == 1;
	if (native)
		require_native_source_policy(conninfo);

	discover_source_identity(conninfo, &systemIdentifier, &databaseOid,
							 &timeline, &sourceDatabase, &sourceAddress,
							 &sourceUser);
	/* A new cluster or database cannot safely resume from this checkpoint. */
	if (SPI_execute(psprintf(
		"SELECT 1 FROM lake_replication.subscriptions AS s "
		"JOIN lake_replication.sources AS src USING (source_id) "
		"WHERE s.subscription_id = %lld AND src.system_identifier = %s::numeric "
		"AND src.database_oid = %s::oid",
		(long long) subscriptionId, systemIdentifier, databaseOid),
		true, 1) != SPI_OK_SELECT || SPI_processed != 1)
		ereport(ERROR,
				(errmsg("lake_replication: ALTER SUBSCRIPTION CONNECTION for \"%s\" "
						"must point to the original source cluster and database",
						subname)));
	if (native && (SPI_execute(psprintf(
			"SELECT 1 FROM lake_replication.native_registration n "
			"JOIN lake_replication.worker_launch_config config USING (subscription_id) "
			"WHERE n.subscription_id=%lld AND n.timeline=%s::bigint "
			"AND n.timeline=(pg_control_checkpoint()).timeline_id AND NOT pg_is_in_recovery() "
			"AND config.destination_database=%s AND config.destination_address=%s",
			(long long) subscriptionId, timeline, quote_literal_cstr(sourceDatabase),
			quote_literal_cstr(sourceAddress)), true, 1) != SPI_OK_SELECT || SPI_processed != 1))
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("lake_replication: native source must remain the original local primary and database")));

	SPI_execute(psprintf("SELECT lake_replication.request_service_stop(%lld)",
							  (long long) subscriptionId), false, 0);
	lock_journal_launch_nowait(subname, subscriptionId);
	record_source_connection(subscriptionId, conninfo, sourceUser, true, false);
	if (SPI_execute(psprintf(
		"UPDATE lake_replication.worker_launch_config "
		"SET source_database = %s, source_address = %s, "
		"config_generation = config_generation + 1 "
		"WHERE subscription_id = %lld",
		quote_literal_cstr(sourceDatabase), quote_literal_cstr(sourceAddress),
		(long long) subscriptionId), false, 0) != SPI_OK_UPDATE ||
		SPI_processed != 1)
		ereport(ERROR,
				(errmsg("lake_replication: launch configuration for \"%s\" is unavailable",
						subname)));

	ereport(NOTICE,
				(errmsg("lake_replication: source connection for \"%s\" updated; "
						"a running supervisor will be restarted", subname)));
}

static void
handle_alter_subscription(AlterSubscriptionStmt *stmt, int64 subscriptionId)
{
    if (!native_operator())
    {
        RequireAuthorized("ALTER SUBSCRIPTION");
    }

	SPI_connect();

    if (delegated_native(subscriptionId))
    {
        if (stmt->kind != ALTER_SUBSCRIPTION_ENABLED)
            ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                            errmsg("delegated native subscriptions allow only ENABLE and DISABLE")));
        run_native_admin_action(get_bool_option(stmt->options, "enabled", true) ? "enable" : "disable",
            psprintf("SELECT lake_replication.manage_delegated_native(%lld::bigint)", (long long) subscriptionId));
        SPI_finish();
        return;
    }
	if (stmt->kind == ALTER_SUBSCRIPTION_CONNECTION)
		handle_connection_update(stmt->subname, subscriptionId, stmt->conninfo);
	else if (stmt->kind == ALTER_SUBSCRIPTION_OPTIONS)
	{
		char	   *credentialFile = get_string_option(stmt->options, "lake_credential_file");
		char	   *journalWorker = get_string_option(stmt->options, "lake_journal_worker");
		int			optionCount = (credentialFile != NULL) + (journalWorker != NULL);

		if (optionCount == 0 || list_length(stmt->options) != optionCount)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("lake_replication: ALTER SUBSCRIPTION SET only "
							"supports lake_credential_file and lake_journal_worker for Iceberg subscriptions")));
		handle_credential_update(stmt->subname, subscriptionId, credentialFile, journalWorker);
	}
	else if (stmt->kind == ALTER_SUBSCRIPTION_ENABLED)
	{
		bool		enabled = get_bool_option(stmt->options, "enabled", true);

		if (!enabled)
		{
			ereport(NOTICE,
					(errmsg("lake_replication: intercepted ALTER SUBSCRIPTION "
							"\"%s\" DISABLE; requesting a graceful stop", stmt->subname)));
			SPI_execute(psprintf("SELECT lake_replication.request_service_stop(%lld)",
								  (long long) subscriptionId), false, 0);
			lock_journal_launch_nowait(stmt->subname, subscriptionId);
			/*
			 * Authoritative stop signal for the launcher (see
			 * handle_drop_subscription for why this, not the cooperative
			 * request above, is what actually guarantees the process goes
			 * away): the launcher's next cycle sees desired_state <>
			 * 'running' for a tracked subscription and calls
			 * TerminateBackgroundWorker on it.
			 */
			SPI_execute(psprintf(
				"UPDATE lake_replication.worker_launch_config "
				"SET desired_state = 'stopped' WHERE subscription_id = %lld",
				(long long) subscriptionId), false, 0);
		}
		else
		{
			ereport(NOTICE,
					(errmsg("lake_replication: intercepted ALTER SUBSCRIPTION "
							"\"%s\" ENABLE; restarting the supervisor", stmt->subname)));
			handle_enable_subscription(stmt->subname, subscriptionId);
		}
	}
	else
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("lake_replication: ALTER SUBSCRIPTION \"%s\" kind %d "
						"is not supported for Iceberg subscriptions",
						stmt->subname, (int) stmt->kind)));
	}

	SPI_finish();
}

/* PostgreSQL removes extension members before the extension itself. Check the
 * tables at their drop hooks so cascades and DROP OWNED follow the same rule.
 * Core already holds the exclusive deletion lock. SnapshotSelf sees current
 * committed data and this transaction's changes even under repeatable read.
 */
static void
check_replication_state_drop(Oid relationId)
{
	char	   *name = get_rel_name(relationId);
	const char *detail;
	bool		spill;
	Oid			extensionId;
	Relation	relation;
	TableScanDesc scan;
	TupleTableSlot *slot;
	AttrNumber	pendingAttr = InvalidAttrNumber;
	bool		blocked = false;

	if (name == NULL)
		return;
	spill = strcmp(name, "native_spill_generations") == 0;
	if (spill)
		detail = "Native spill cleanup is still pending.";
	else if (strcmp(name, "pending_cleanup") == 0)
		detail = "Source slot cleanup is still pending.";
	else if (strcmp(name, "subscriptions") == 0 ||
			 strcmp(name, "worker_launch_config") == 0 ||
			 strcmp(name, "native_registration") == 0)
		detail = "Lake subscriptions are still registered.";
	else
		return;

	extensionId = get_extension_oid("lake_replication", true);
	if (!OidIsValid(extensionId) ||
		getExtensionOfObject(RelationRelationId, relationId) != extensionId)
		return;

	relation = table_open(relationId, NoLock);
	if (spill)
		pendingAttr = get_attnum(relationId, "cleanup_pending");
	scan = table_beginscan(relation, SnapshotSelf, 0, NULL);
	slot = table_slot_create(relation, NULL);
	while (table_scan_getnextslot(scan, ForwardScanDirection, slot))
	{
		if (AttrNumberIsForUserDefinedAttr(pendingAttr) &&
			TupleDescAttr(RelationGetDescr(relation), pendingAttr - 1)->atttypid == BOOLOID)
		{
			bool		isnull;
			Datum		pending = slot_getattr(slot, pendingAttr, &isnull);

			if (!isnull && !DatumGetBool(pending))
				continue;
		}
		blocked = true;
		break;
	}
	ExecDropSingleTupleTableSlot(slot);
	table_endscan(scan);
	table_close(relation, NoLock);

	if (blocked)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("cannot drop extension lake_replication while replication state remains"),
				 errdetail_internal("%s", detail),
				 errhint("Drop lake subscriptions and let source slot and spill cleanup finish before removing the extension.")));
}

static void
lake_object_access(ObjectAccessType access, Oid classId, Oid objectId, int subId,
				   void *arg)
{
	if (access == OAT_DROP && classId == RelationRelationId && subId == 0)
		check_replication_state_drop(objectId);
	if (prev_object_access)
		prev_object_access(access, classId, objectId, subId, arg);
}

static void
lake_ProcessUtility(PlannedStmt *pstmt, const char *queryString,
					bool readOnlyTree,
					ProcessUtilityContext context,
					ParamListInfo params,
					QueryEnvironment *queryEnv,
					DestReceiver *dest, QueryCompletion *qc)
{
	Node	   *parsetree = pstmt->utilityStmt;

	if (IsA(parsetree, CreateSubscriptionStmt))
	{
		CreateSubscriptionStmt *stmt = (CreateSubscriptionStmt *) parsetree;
		char	   *target = get_string_option(stmt->options, "lake_target");

		if (target && strcmp(target, "iceberg") == 0)
		{
			handle_create_subscription(stmt);
			return;
		}
	}
	else if (IsA(parsetree, DropSubscriptionStmt))
	{
		DropSubscriptionStmt *stmt = (DropSubscriptionStmt *) parsetree;
		int64		subscriptionId;

		SPI_connect();
		subscriptionId = lake_subscription_id(stmt->subname);
		SPI_finish();

		if (subscriptionId >= 0)
		{
			handle_drop_subscription(stmt, subscriptionId, context);
			return;
		}
	}
	else if (IsA(parsetree, AlterSubscriptionStmt))
	{
		AlterSubscriptionStmt *stmt = (AlterSubscriptionStmt *) parsetree;
		int64		subscriptionId;

		SPI_connect();
		subscriptionId = lake_subscription_id(stmt->subname);
		SPI_finish();

		if (subscriptionId >= 0)
		{
			handle_alter_subscription(stmt, subscriptionId);
			return;
		}
	}

	if (prev_ProcessUtility)
		prev_ProcessUtility(pstmt, queryString, readOnlyTree, context, params,
							queryEnv, dest, qc);
	else
		standard_ProcessUtility(pstmt, queryString, readOnlyTree, context,
								params, queryEnv, dest, qc);
}

void
_PG_init(void)
{
	DefineCustomStringVariable("lake_replication.log_directory",
							   "Private directory for worker stdout/stderr; empty uses lake_replication_logs under the data directory.",
							   NULL,
							   &LogDirectory,
							   "",
							   PGC_SUSET,
							   0,
							   check_log_directory, NULL, NULL);

	/*
	 * PGC_POSTMASTER: only meaningful to the launcher this same _PG_init
	 * call registers below (a static background worker, started once at
	 * postmaster startup, requiring shared_preload_libraries), so reading
	 * it later or in a different session would be misleading.
	 */
	/*
	 * PGC_SIGHUP, not PGC_POSTMASTER: this value only ever actually takes
	 * effect at the launcher's own startup (registered below, once, at
	 * postmaster start), so PGC_POSTMASTER would describe its real-world
	 * behavior more precisely -- but a value set via ALTER SYSTEM before
	 * this library has ever been loaded is held as a generic placeholder
	 * until some DefineCustom*Variable call gives it a real type and
	 * context, and PostgreSQL refuses to promote a placeholder into a
	 * PGC_POSTMASTER variable at this point in startup ("cannot create
	 * PGC_POSTMASTER variables after startup"), only into PGC_SIGHUP or
	 * lower. PGC_SIGHUP is otherwise inert here: reloading does not make
	 * the already-running launcher re-read it.
	 */
    DefineCustomStringVariable("lake_replication.database_name",
        "Deprecated compatibility setting; pg_extension_base manages each installed database.",
        NULL, &LegacyDatabaseName, NULL, PGC_SIGHUP, 0, NULL, NULL, NULL);
    DefineCustomBoolVariable("lake_replication.allow_legacy_binding_upgrade",
        "Allow explicit adoption of stopped legacy bindings during a verified original-destination upgrade.",
        NULL, &AllowLegacyBindingUpgrade, false, PGC_SUSET, 0, NULL, NULL, NULL);
    DefineCustomBoolVariable("lake_replication.group_independent_inserts",
        "Coalesce pure INSERT batches by side-effect-free local Iceberg target; preserve per-table order and atomic publication.",
        NULL, &GroupIndependentInserts, false, PGC_SUSET, 0, NULL, NULL, NULL);
    DefineCustomIntVariable("lake_replication.publish_interval_ms",
        "Optional coalescing delay for pending journal work; captured when a receiver cycle starts.",
        NULL, &PublishIntervalMs, 0, 0, 60000, PGC_SUSET, 0, NULL, NULL, NULL);
    DefineCustomIntVariable("lake_replication.initial_copy_pause_ms",
        "Post-commit pause per initial-copy chunk; captured when a copy starts.",
        NULL, &InitialCopyPauseMs, 40, 0, 1000, PGC_SUSET, 0, NULL, NULL, NULL);

	DefineCustomStringVariable("lake_replication.credential_file",
							   "Default absolute path to the owner-only worker credential file. "
							   "The file may provide source/destination users, passwords, "
							   "and TLS settings. A subscription may override and reload it "
							   "with lake_credential_file.",
							   NULL,
							   &CredentialFile,
							   NULL,
							   PGC_SIGHUP,
							   0,
							   check_credential_file, NULL, NULL);

	DefineCustomIntVariable("lake_replication.launcher_naptime_ms",
							"How often the launcher polls worker_launch_config for "
							"subscriptions to start or stop.",
							NULL,
							&LauncherNaptimeMs,
							1000, 50, 60000,
							PGC_SIGHUP,
							0,
							NULL, NULL, NULL);

	/* pg_extension_base registers one launcher in each installed database. */

	prev_ProcessUtility = ProcessUtility_hook;
	ProcessUtility_hook = lake_ProcessUtility;
	prev_object_access = object_access_hook;
	object_access_hook = lake_object_access;
}

/* One instance-wide bulk transaction, including engine commit. PostgreSQL owns
 * interruptible waits, savepoint rollback and backend-death cleanup. Streaming
 * and PostgreSQL staging do not request this permit. This is not authorization
 * or a bound on total engine/staging memory.
 */
PG_FUNCTION_INFO_V1(lake_replication_admit_bulk);

Datum
lake_replication_admit_bulk(PG_FUNCTION_ARGS)
{
    LOCKTAG tag;

    SET_LOCKTAG_ADVISORY(tag, InvalidOid, 0x4c524550U, 2, 1);
    if (!LockHeldByMe(&tag, ExclusiveLock, false))
        (void) LockAcquire(&tag, ExclusiveLock, false, false);
    PG_RETURN_VOID();
}

/* Four managed streaming transactions: use any available transaction slot. If full,
 * join one slot's native queue. This bounds concurrency but does not promise a
 * single global FIFO; PostgreSQL owns cancellation and rollback cleanup.
 */
PG_FUNCTION_INFO_V1(lake_replication_admit_stream);

Datum
lake_replication_admit_stream(PG_FUNCTION_ARGS)
{
    LOCKTAG tags[4];
    int i;

    for (i = 0; i < 4; i++)
    {
        SET_LOCKTAG_ADVISORY(tags[i], InvalidOid, 0x4c524550U, 3 + i, 1);
        if (LockHeldByMe(&tags[i], ExclusiveLock, false))
            PG_RETURN_VOID();
    }
    for (i = 0; i < 4; i++)
        if (LockAcquire(&tags[i], ExclusiveLock, false, true) != LOCKACQUIRE_NOT_AVAIL)
            PG_RETURN_VOID();
    (void) LockAcquire(&tags[MyProcPid % 4], ExclusiveLock, false, false);
    PG_RETURN_VOID();
}

/* Initial-copy append admission: distinct from bulk and streaming engine slots. */
PG_FUNCTION_INFO_V1(lake_replication_admit_staging);

Datum
lake_replication_admit_staging(PG_FUNCTION_ARGS)
{
    LOCKTAG tag;

    SET_LOCKTAG_ADVISORY(tag, InvalidOid, 0x4c524550U, 71, 1);
    if (!LockHeldByMe(&tag, ExclusiveLock, false))
        (void) LockAcquire(&tag, ExclusiveLock, false, false);
    PG_RETURN_VOID();
}

/* Session leases bound admitted native COPY pipelines, including publication,
 * across databases. Acquire on the staging connection before opening a source
 * snapshot. A dead backend releases its lease; that worker cannot stage another
 * chunk. This is not a hard CPU or remote-snapshot-retention bound.
 */
PG_FUNCTION_INFO_V1(lake_replication_admit_initial_copy);

Datum
lake_replication_admit_initial_copy(PG_FUNCTION_ARGS)
{
    LOCKTAG tags[4];
    LOCKTAG gate;
    int i;

    for (i = 0; i < 4; i++)
    {
        SET_LOCKTAG_ADVISORY(tags[i], InvalidOid, 0x4c524550U, 80 + i, 1);
        if (LockHeldByMe(&tags[i], ExclusiveLock, false))
            PG_RETURN_VOID();
    }
    /* One contender scans all slots; later arrivals queue behind it. Never
     * pin a long-lived copy to an occupied slot while another slot is free.
     * The transaction gate is released automatically on cancellation/error.
     */
    SET_LOCKTAG_ADVISORY(gate, InvalidOid, 0x4c524550U, 84, 1);
    (void) LockAcquire(&gate, ExclusiveLock, false, false);
    for (;;)
    {
        CHECK_FOR_INTERRUPTS();
        for (i = 0; i < 4; i++)
            if (LockAcquire(&tags[i], ExclusiveLock, true, true) != LOCKACQUIRE_NOT_AVAIL)
            {
                (void) LockRelease(&gate, ExclusiveLock, false);
                PG_RETURN_VOID();
            }
        (void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
                         100L, 0);
        ResetLatch(MyLatch);
    }
}

PG_FUNCTION_INFO_V1(lake_replication_assert_initial_copy_lease);

Datum
lake_replication_assert_initial_copy_lease(PG_FUNCTION_ARGS)
{
    LOCKTAG tag;
    int i;

    for (i = 0; i < 4; i++)
    {
        SET_LOCKTAG_ADVISORY(tag, InvalidOid, 0x4c524550U, 80 + i, 1);
        if (LockHeldByMe(&tag, ExclusiveLock, false))
            PG_RETURN_VOID();
    }
    ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                    errmsg("managed initial copy requires a live initial-copy lease")));
    PG_RETURN_VOID();
}

/* Use the PostgreSQL OS user's unprivileged availability. Opening the
 * directory once keeps the capacity and device readings on the same mount,
 * including when the administrator has symlinked pg_wal to a separate mount.
 */
static bool
native_filesystem_sample(const char *path, dev_t *device, int64 *available)
{
    int fd = OpenTransientFile(path, O_RDONLY | O_DIRECTORY);
    struct stat identity;
    struct statvfs space;
    bool valid;

    if (fd < 0)
        return false;
    valid = fstat(fd, &identity) == 0 && fstatvfs(fd, &space) == 0;
    CloseTransientFile(fd);
    if (!valid || space.f_frsize == 0 ||
        space.f_bavail > PG_INT64_MAX / space.f_frsize)
        return false;
    *device = identity.st_dev;
    *available = (int64) (space.f_bavail * (uint64) space.f_frsize);
    return true;
}

PG_FUNCTION_INFO_V1(lake_replication_sample_native_filesystems);

Datum
lake_replication_sample_native_filesystems(PG_FUNCTION_ARGS)
{
    TupleDesc description;
    Datum values[3] = {0};
    bool nulls[3] = {true, true, true};
    dev_t data_device = 0;
    dev_t wal_device = 0;
    int64 data_bytes, wal_bytes;
    char *wal_path = psprintf("%s/pg_wal", DataDir);

    if (get_call_result_type(fcinfo, NULL, &description) != TYPEFUNC_COMPOSITE)
        elog(ERROR, "native filesystem sample requires a composite result");
    description = BlessTupleDesc(description);
    if (native_filesystem_sample(DataDir, &data_device, &data_bytes))
    {
        values[0] = Int64GetDatum(data_bytes);
        nulls[0] = false;
    }
    if (native_filesystem_sample(wal_path, &wal_device, &wal_bytes))
    {
        values[1] = Int64GetDatum(wal_bytes);
        nulls[1] = false;
    }
    if (!nulls[0] && !nulls[1])
    {
        values[2] = BoolGetDatum(data_device == wal_device);
        nulls[2] = false;
    }
    PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(description, values, nulls)));
}

#define NATIVE_SPILL_DIRECTORY "lake_replication_spill"
#define NATIVE_SPILL_IDENTITY "lake_replication_spill.identity"
#define SPILL_DIRECTORY_FLAGS (O_RDONLY | O_NOFOLLOW | O_DIRECTORY | O_CLOEXEC)

static bool
same_spill_identity(const struct stat *a, const struct stat *b)
{
    return a->st_dev == b->st_dev && a->st_ino == b->st_ino;
}

/* Walk the configured absolute path without following directory symlinks.
 * On Linux, O_PATH lets us traverse an execute-only ancestor. The caller
 * separately anchors the resulting directory to the backend's cwd.
 */
static int
open_spill_pgdata(void)
{
    char *path = pstrdup(DataDir);
    char *saveptr;
    char *component = strtok_r(path, "/", &saveptr);
    int ancestor_flags = SPILL_DIRECTORY_FLAGS;
    int fd;

#ifdef O_PATH
    ancestor_flags = O_PATH | O_NOFOLLOW | O_DIRECTORY | O_CLOEXEC;
#endif
    fd = open("/", ancestor_flags);
    while (fd >= 0 && component != NULL)
    {
        char *next = strtok_r(NULL, "/", &saveptr);
        int child = openat(fd, component, next == NULL ? SPILL_DIRECTORY_FLAGS : ancestor_flags);
        int saved_errno = errno;

        close(fd);
        fd = child;
        component = next;
        errno = saved_errno;
    }
    pfree(path);
    return fd;
}

static bool
stat_spill_path(int parent, const char *name, struct stat *identity)
{
    if (fstatat(parent, name, identity, AT_SYMLINK_NOFOLLOW) == 0)
        return true;
    if (errno != ENOENT)
        ereport(ERROR, (errcode_for_file_access(),
                        errmsg("could not inspect managed spill path \"%s\": %m", name)));
    return false;
}

static void
assert_spill_path(int parent, const char *name, const struct stat *expected)
{
    struct stat identity;

    if (!stat_spill_path(parent, name, &identity) ||
        !same_spill_identity(&identity, expected) ||
        identity.st_mode != expected->st_mode || identity.st_uid != expected->st_uid)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("managed spill path \"%s\" changed identity or permissions", name)));
}

static int
open_spill_directory(int parent, const char *name, bool create, struct stat *identity)
{
    int fd;

    if (create && mkdirat(parent, name, 0700) < 0)
        ereport(ERROR, (errcode_for_file_access(),
                        errmsg("could not create managed spill directory \"%s\": %m", name)));
    fd = openat(parent, name, SPILL_DIRECTORY_FLAGS);
    if (fd < 0)
        ereport(ERROR, (errcode_for_file_access(),
                        errmsg("could not open managed spill directory \"%s\": %m", name)));
    if (fstat(fd, identity) < 0)
    {
        int saved_errno = errno;

        close(fd);
        errno = saved_errno;
        ereport(ERROR, (errcode_for_file_access(),
                        errmsg("could not inspect managed spill directory \"%s\": %m", name)));
    }
    if (identity->st_uid != geteuid() || (identity->st_mode & 07777) != 0700)
    {
        close(fd);
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("managed spill directory \"%s\" must be PostgreSQL-owned with mode 0700", name)));
    }
    return fd;
}

static void
assert_spill_step_fits(int fd, uint64 step, uint64 budget)
{
    struct statvfs space;
    uint64 unit;
    uint64 budget_units;
    uint64 step_units;

    if (fstatvfs(fd, &space) < 0)
        ereport(ERROR, (errcode_for_file_access(),
                        errmsg("could not sample managed spill filesystem: %m")));
    unit = space.f_frsize;
    if (unit == 0 || space.f_favail > space.f_files || space.f_bavail > PG_UINT64_MAX / unit)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("managed spill filesystem accounting is unavailable")));

    /* Match the worker's rounded extent plus one unit each for the claim
     * directory and file metadata. Compare units to avoid overflow.
     */
    budget_units = budget / unit;
    step_units = step / unit + (step % unit != 0);
    if (budget_units < 2 || step_units > budget_units - 2)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("managed spill byte limits cannot fit one allocation-rounded reservation step")));
}

static void
sync_spill_path(int fd, const char *name)
{
    if (fsync(fd) < 0)
        ereport(ERROR, (errcode_for_file_access(),
                        errmsg("could not sync managed spill path \"%s\": %m", name)));
}

PG_FUNCTION_INFO_V1(lake_replication_provision_native_spill);

Datum
lake_replication_provision_native_spill(PG_FUNCTION_ARGS)
{
    int64 step_bytes = PG_GETARG_INT64(0);
    int64 budget = Min(PG_GETARG_INT64(1), PG_GETARG_INT64(2));
    LOCKTAG lock;
    volatile int pgdata_fd = -1, parent_fd = -1, data_fd = -1, registry_fd = -1, identity_fd = -1;
    struct stat pgdata, cwd, parent, data, registry, marker;
    StringInfoData result;

    if (step_bytes <= 0 || budget < step_bytes)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("managed spill byte limits must fit a positive reservation step")));
    if (!is_absolute_path(DataDir))
        elog(ERROR, "managed spill requires an absolute PostgreSQL data directory");

    /* The directories and marker are shared by all databases in the primary.
     * Use a cluster-wide lock even if callers configure unrelated streams.
     */
    SET_LOCKTAG_ADVISORY(lock, InvalidOid, 0x4c524550U, 86, 3);
    (void) LockAcquire(&lock, ExclusiveLock, false, false);
    PG_TRY();
    {
        struct stat marker_path;
        bool has_tree, has_marker;
        char *binding;
        size_t binding_length;

        pgdata_fd = open_spill_pgdata();
        if (pgdata_fd < 0 || fstat(pgdata_fd, &pgdata) < 0 || stat(".", &cwd) < 0)
            ereport(ERROR, (errcode_for_file_access(),
                            errmsg("could not safely open the PostgreSQL data directory for managed spill: %m")));
        if (!same_spill_identity(&pgdata, &cwd) || pgdata.st_uid != geteuid() ||
            ((pgdata.st_mode & 07777) != 0700 && (pgdata.st_mode & 07777) != 0750))
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                            errmsg("managed spill requires the PostgreSQL working directory with mode 0700 or 0750")));

        has_tree = stat_spill_path(pgdata_fd, NATIVE_SPILL_DIRECTORY, &parent);
        has_marker = stat_spill_path(pgdata_fd, NATIVE_SPILL_IDENTITY, &marker_path);
        if (has_tree != has_marker)
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                            errmsg("managed spill tree and identity marker must both exist or both be absent")));
        if (has_marker && (!S_ISREG(marker_path.st_mode) || marker_path.st_uid != geteuid() ||
                           (marker_path.st_mode & 07777) != 0600 || marker_path.st_nlink != 1 ||
                           marker_path.st_dev != pgdata.st_dev))
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                            errmsg("managed spill identity marker must be a private PostgreSQL-owned file with mode 0600")));

        if (!has_tree)
            assert_spill_step_fits(pgdata_fd, step_bytes, budget);
        parent_fd = open_spill_directory(pgdata_fd, NATIVE_SPILL_DIRECTORY, !has_tree, &parent);
        data_fd = open_spill_directory(parent_fd, "data", !has_tree, &data);
        registry_fd = open_spill_directory(parent_fd, "registry", !has_tree, &registry);
        if (same_spill_identity(&pgdata, &parent) || same_spill_identity(&pgdata, &data) ||
            same_spill_identity(&pgdata, &registry) || same_spill_identity(&parent, &data) ||
            same_spill_identity(&parent, &registry) || same_spill_identity(&data, &registry))
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                            errmsg("managed spill requires distinct data and registry directories")));

        /* The marker is outside the pinned tree so losing the whole tree is
         * distinguishable from first use. Only an entirely absent tree may
         * be created. Keep interrupted/partial provisioning fail-closed.
         */
        binding = psprintf("1 " UINT64_FORMAT " " UINT64_FORMAT " " UINT64_FORMAT " "
                           UINT64_FORMAT " " UINT64_FORMAT " " UINT64_FORMAT "\n",
                           (uint64) parent.st_dev, (uint64) parent.st_ino,
                           (uint64) data.st_dev, (uint64) data.st_ino,
                           (uint64) registry.st_dev, (uint64) registry.st_ino);
        binding_length = strlen(binding);
        if (!has_marker)
        {
            ssize_t written;

            sync_spill_path(data_fd, "data");
            sync_spill_path(registry_fd, "registry");
            sync_spill_path(parent_fd, NATIVE_SPILL_DIRECTORY);
            sync_spill_path(pgdata_fd, "data_directory");

            identity_fd = openat(pgdata_fd, NATIVE_SPILL_IDENTITY,
                                 O_CREAT | O_EXCL | O_WRONLY | O_NOFOLLOW | O_CLOEXEC, 0600);
            if (identity_fd < 0)
                ereport(ERROR, (errcode_for_file_access(),
                                errmsg("could not create managed spill identity marker: %m")));
            written = pg_pwrite(identity_fd, binding, binding_length, 0);
            if (written != (ssize_t) binding_length)
            {
                if (written >= 0)
                    errno = ENOSPC;
                ereport(ERROR, (errcode_for_file_access(),
                                errmsg("could not write managed spill identity marker: %m")));
            }
        }
        else
        {
            identity_fd = openat(pgdata_fd, NATIVE_SPILL_IDENTITY,
                                 O_RDONLY | O_NONBLOCK | O_NOFOLLOW | O_CLOEXEC);
            if (identity_fd < 0)
                ereport(ERROR, (errcode_for_file_access(),
                                errmsg("could not open managed spill identity marker: %m")));
        }
        if (fstat(identity_fd, &marker) < 0)
            ereport(ERROR, (errcode_for_file_access(),
                            errmsg("could not inspect managed spill identity marker: %m")));
        if (!S_ISREG(marker.st_mode) || marker.st_uid != geteuid() ||
            (marker.st_mode & 07777) != 0600 || marker.st_nlink != 1 ||
            marker.st_dev != pgdata.st_dev || marker.st_size != (off_t) binding_length ||
            (has_marker && !same_spill_identity(&marker_path, &marker)))
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                            errmsg("managed spill identity marker changed or is invalid")));
        if (has_marker)
        {
            char *stored = palloc(binding_length);

            if (pg_pread(identity_fd, stored, binding_length, 0) != (ssize_t) binding_length ||
                memcmp(stored, binding, binding_length) != 0)
                ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                                errmsg("managed spill directory identity differs from its marker")));
            pfree(stored);
        }

        assert_spill_path(AT_FDCWD, DataDir, &pgdata);
        assert_spill_path(pgdata_fd, NATIVE_SPILL_DIRECTORY, &parent);
        assert_spill_path(pgdata_fd, NATIVE_SPILL_IDENTITY, &marker);
        assert_spill_path(parent_fd, "data", &data);
        assert_spill_path(parent_fd, "registry", &registry);
        assert_spill_step_fits(data_fd, step_bytes, budget);
        /* Also finish a prior, interrupted fsync of an intact marker. */
        sync_spill_path(identity_fd, NATIVE_SPILL_IDENTITY);
        sync_spill_path(pgdata_fd, "data_directory");
        pfree(binding);
    }
    PG_FINALLY();
    {
        if (identity_fd >= 0)
            close(identity_fd);
        if (registry_fd >= 0)
            close(registry_fd);
        if (data_fd >= 0)
            close(data_fd);
        if (parent_fd >= 0)
            close(parent_fd);
        if (pgdata_fd >= 0)
            close(pgdata_fd);
        (void) LockRelease(&lock, ExclusiveLock, false);
    }
    PG_END_TRY();

    initStringInfo(&result);
    appendStringInfoString(&result, "{\"root\":");
    escape_json(&result, psprintf("%s/" NATIVE_SPILL_DIRECTORY "/data", DataDir));
    appendStringInfoString(&result, ",\"registry\":");
    escape_json(&result, psprintf("%s/" NATIVE_SPILL_DIRECTORY "/registry", DataDir));
    appendStringInfo(&result, ",\"root_device\":" UINT64_FORMAT ",\"root_inode\":" UINT64_FORMAT
                     ",\"registry_device\":" UINT64_FORMAT ",\"registry_inode\":" UINT64_FORMAT "}",
                     (uint64) data.st_dev, (uint64) data.st_ino,
                     (uint64) registry.st_dev, (uint64) registry.st_ino);
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(result.data)));
}
