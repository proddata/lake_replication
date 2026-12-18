/* Private diagnostics; compiled into pg_lake_engine only in the child image. */
#include "storage/ipc.h"
#include "access/xact.h"
#include "utils/guc.h"
#include "utils/fmgrprotos.h"
#include "utils/memutils.h"
#include "utils/builtins.h"
#include "miscadmin.h"
#include "/opt/lake-native-profile/profile.h"

bool LnpEnabled = false;
static bool LnpRecording = false, LnpRegistered = false;
static bool LnpTransactionMode = false, LnpXactRegistered = false;
static char LnpBoundary[64];
static double LnpStartedWall, LnpStartedCpu;
static int LnpDepth;
static uint64 LnpAborts;
static double LnpChildWall[64], LnpChildCpu[64];
static const char *LnpNames[] = {
 "csv_row", "csv_write_buffer", "csv_startup", "csv_shutdown",
 "convert_csv", "write_query_result", "engine_query", "engine_wait",
 "catalog_load", "file_prune", "prepare_csv", "apply_file_modifications",
 "native_table_lock", "cow_prepare", "engine_connect", "engine_send",
 "cow_delete_parquet", "metadata_changes", "insert_file_metadata", "delete_file", "jsonb_populate_record"
};
typedef struct LnpCounter { uint64 calls, amount; double wall, cpu, selfWall, selfCpu; } LnpCounter;
static LnpCounter LnpCounters[21];
static double LnpClock(clockid_t which) {
 struct timespec ts;
 if (clock_gettime(which, &ts) != 0) elog(ERROR, "native profile clock unavailable");
 return (double) ts.tv_sec + (double) ts.tv_nsec / 1e9;
}
LnpMark LnpEnter(void) {
 if (LnpDepth >= 64) elog(ERROR, "native profile nesting overflow");
 LnpMark mark = {LnpClock(CLOCK_MONOTONIC), LnpClock(CLOCK_PROCESS_CPUTIME_ID), LnpDepth};
 LnpChildWall[LnpDepth] = LnpChildCpu[LnpDepth] = 0;
 LnpDepth++;
 return mark;
}
void LnpLeave(LnpMark mark, int metric, uint64 amount) {
 double cpu = LnpClock(CLOCK_PROCESS_CPUTIME_ID) - mark.cpu;
 double wall = LnpClock(CLOCK_MONOTONIC) - mark.wall;
 if (LnpDepth != mark.depth + 1 || metric < 0 || metric >= 21)
  elog(ERROR, "native profile stack mismatch");
 LnpDepth--;
 LnpCounter *c = &LnpCounters[metric];
 c->calls++; c->amount += amount; c->wall += wall; c->cpu += cpu;
 c->selfWall += Max(0, wall - LnpChildWall[LnpDepth]);
 c->selfCpu += Max(0, cpu - LnpChildCpu[LnpDepth]);
 if (LnpDepth > 0) { LnpChildWall[LnpDepth-1] += wall; LnpChildCpu[LnpDepth-1] += cpu; }
}
PG_FUNCTION_INFO_V1(lake_direct_profile_populate_record);
Datum lake_direct_profile_populate_record(PG_FUNCTION_ARGS) {
 if (!LnpEnabled) return jsonb_populate_record(fcinfo);
 LnpMark mark=LnpEnter();
 Datum value=jsonb_populate_record(fcinfo);
 LnpLeave(mark,20,1);
 return value;
}
static void LnpExit(int code, Datum arg) {
 if (!LnpRecording) return;
 double wall = LnpClock(CLOCK_MONOTONIC) - LnpStartedWall;
 double cpu = LnpClock(CLOCK_PROCESS_CPUTIME_ID) - LnpStartedCpu;
 LnpEnabled = false;
 StringInfoData out; initStringInfo(&out);
 appendStringInfo(&out,"{\"boundary\":\"%s\",\"pid\":%d,\"exit_code\":%d,\"unfinished_depth\":%d,\"wall_seconds\":%.9f,\"backend_cpu_seconds\":%.9f,\"stages\":[", LnpBoundary,MyProcPid,code,LnpDepth,wall,cpu);
 bool first = true;
 for (int i=0;i<21;i++) {
  LnpCounter *c=&LnpCounters[i]; if (!c->calls) continue;
  if (!first) appendStringInfoChar(&out, ','); first=false;
  appendStringInfo(&out,"{\"name\":\"%s\",\"calls\":%llu,\"amount\":%llu,\"wall_seconds\":%.9f,\"backend_cpu_seconds\":%.9f,\"self_wall_seconds\":%.9f,\"self_backend_cpu_seconds\":%.9f}", LnpNames[i],(unsigned long long)c->calls,(unsigned long long)c->amount,c->wall,c->cpu,c->selfWall,c->selfCpu);
 }
 appendStringInfo(&out,"],\"aborted_calls\":%llu}",(unsigned long long)LnpAborts);
 elog(LOG,"lake_native_profile %s",out.data);
 pfree(out.data);
}
static void LnpFinishTransaction(XactEvent event, void *arg) {
 if (!LnpTransactionMode || !LnpRecording) return;
 if (event == XACT_EVENT_COMMIT)
  LnpExit(0, (Datum) 0);
 else if (event != XACT_EVENT_ABORT)
  return;
 LnpRecording = LnpEnabled = false;
}
PG_FUNCTION_INFO_V1(lake_direct_stage_profile);
Datum lake_direct_stage_profile(PG_FUNCTION_ARGS) {
 int mode = PG_GETARG_INT32(0);
 if (!superuser()) elog(ERROR,"native profile requires superuser");
 if (mode < 1 || mode > 3) elog(ERROR,"invalid native profile mode");
 if (LnpRecording) elog(ERROR,"one profiled publication per backend required");
 memset(LnpCounters,0,sizeof(LnpCounters)); LnpDepth=0; LnpAborts=0;
 const char *boundary = GetConfigOption("lake_direct.profile_boundary",false,false);
 strlcpy(LnpBoundary,boundary,sizeof(LnpBoundary));
 LnpTransactionMode = mode == 3;
 if (LnpTransactionMode && !LnpXactRegistered) {
  RegisterXactCallback(LnpFinishTransaction, NULL);
  LnpXactRegistered = true;
 }
 if (!LnpTransactionMode && !LnpRegistered) { on_proc_exit(LnpExit,0); LnpRegistered=true; }
 LnpStartedWall=LnpClock(CLOCK_MONOTONIC); LnpStartedCpu=LnpClock(CLOCK_PROCESS_CPUTIME_ID);
 LnpRecording=true; LnpEnabled=(mode!=2);
 PG_RETURN_VOID();
}
