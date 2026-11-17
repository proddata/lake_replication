#!/usr/bin/env python3
"""Diagnostic native stage CPU/wall counters on the coordinated direct runtime."""
import argparse
import json
import os
import re
import sys
import time
from wal_direct_profile import DirectProfile
from probe import ROOT

class NativeStages(DirectProfile):
    def __init__(self, windows=8, mode='enabled', workload='mixed'):
        super().__init__(windows=windows)
        self.stage_mode=mode;self.workload=workload
        self.evidence.update(scope=__doc__,stage_mode=mode,workload_pattern=workload,
            methodology=self.evidence['methodology']+' Native counters are backend-local, opt-in and emitted on sink-backend exit after COMMIT. They measure CLOCK_PROCESS_CPUTIME_ID and monotonic wall time. Inclusive counters nest; self counters subtract nested instrumented calls and may be summed within this backend. CPU excludes engine processes and other PostgreSQL workers. Wall minus CPU includes scheduling, quota and IPC waits; it is not an isolated storage-wait timer. PostgreSQL CSV bytes include headers and newlines. Engine dispatch includes conversion, encoding and storage work remotely; those internal engine phases are not separately measured. Source writes, verification and resource/catalog observers occur outside backend timing. The baseline uses the uninstrumented coordinated image; disabled mode records backend totals with stage counters off. Diagnostic-only, not offered-load capacity qualification.')

    def provenance(self):
        super().provenance()
        image=os.environ['PUSH_PG_LAKE_IMAGE']
        code="from pathlib import Path;import json,hashlib;p=Path('/usr/share/pg_lake/lake-direct-stage-profile.json');print(json.dumps(dict(marker=json.loads(p.read_text()) if p.exists() else None,libraries={name:hashlib.sha256((Path('/usr/lib/postgresql/18/lib')/(name+'.so')).read_bytes()).hexdigest() for name in ['pg_lake_engine','pg_lake_table']})))"
        self.evidence['stage_runtime']=json.loads(self.command(['docker','run','--rm','--entrypoint','python3',image,'-c',code]).stdout)
        marker=self.evidence['stage_runtime']['marker']
        if (self.stage_mode=='baseline') != (marker is None):raise RuntimeError('stage mode/runtime marker mismatch')
        if marker:
            for name,metrics in marker['libraries'].items():
                if metrics['after']!=self.evidence['stage_runtime']['libraries'][name]:raise RuntimeError('native profile library marker mismatch')

    def bootstrap(self):
        if os.environ.get('WAL_DIRECT_PRELOCK')!='1':raise RuntimeError('stage profiling requires coordinated runtime')
        super().bootstrap()
        if self.stage_mode=='baseline':return
        self.sql("""CREATE FUNCTION lake_direct.profile_populate_record(anyelement,jsonb) RETURNS anyelement
          AS '$libdir/pg_lake_engine','lake_direct_profile_populate_record' LANGUAGE C STABLE PARALLEL SAFE CALLED ON NULL INPUT;
          REVOKE ALL ON FUNCTION lake_direct.profile_populate_record(anyelement,jsonb) FROM PUBLIC;
          CREATE TYPE lake_direct.profile_types AS (i bigint,n numeric(38,4),raw bytea,document jsonb,note text,at timestamp,z timestamptz)""")
        self.check('JSON conversion wrapper preserves type/null values',self.value("""SELECT bool_and(
          jsonb_populate_record(NULL::lake_direct.profile_types,x) IS NOT DISTINCT FROM
          lake_direct.profile_populate_record(NULL::lake_direct.profile_types,x)) FROM (VALUES
          (NULL::jsonb), ('{}'::jsonb), ('{"i":null,"document":null,"note":null}'::jsonb),
          (jsonb_build_object('i',9223372036854775807::bigint,'n',1234567890123456789012345678901234.1234::numeric,
            'raw',E'\\\\x00ff','document',jsonb_build_object('n',123456789012345678901234567890123456789::numeric),
            'note',E'quote \" slash \\\\ tab\\t newline\\n ü','at','2026-11-16 12:34:56.123456','z','2026-11-16 12:34:56+01'))) v(x)"""),'t')
        definition=self.value("SELECT pg_get_functiondef('lake_replication.profile_original_apply_change_run(text,regclass,jsonb[],jsonb[])'::regprocedure)")
        if 'jsonb_populate_record' not in definition:raise RuntimeError('JSON conversion call site missing')
        self.sql(definition.replace('jsonb_populate_record','lake_direct.profile_populate_record'))
        mode=1 if self.stage_mode=='enabled' else 2
        self.sql(f"""CREATE FUNCTION lake_direct.stage_profile(integer) RETURNS void
          AS '$libdir/pg_lake_engine','lake_direct_stage_profile' LANGUAGE C STRICT;
          REVOKE ALL ON FUNCTION lake_direct.stage_profile(integer) FROM PUBLIC;
          CREATE OR REPLACE FUNCTION lake_direct.publish(p_previous pg_lsn,p_commit pg_lsn,p_end pg_lsn,p_changes jsonb,p_transactions bigint DEFAULT 1)
          RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,lake_direct AS $$
          BEGIN
            PERFORM set_config('lake_direct.profile_boundary',p_end::text,true);
            PERFORM lake_direct.stage_profile({mode});
            RETURN lake_direct.profile_original_publish(p_previous,p_commit,p_end,p_changes,p_transactions);
          END $$;""")

    def run_window(self,session,phase,number):
        super().run_window(session,phase,number)
        if self.stage_mode=='baseline':return
        record=self.evidence['windows'][-1]
        log=(self.output/f'{phase}-{number:03d}.log').read_text()
        boundary=re.search(r'direct_phase end_lsn=(\S+)',log).group(1)
        deadline=time.monotonic()+10
        while True:
            logs=self.command(self.compose+['logs','--no-color','postgres']).stdout
            matches=[json.loads(m) for m in re.findall(r'lake_native_profile (\{[^\n]+\})',logs)]
            found=[m for m in matches if m['boundary']==boundary]
            if found:break
            if time.monotonic()>deadline:raise RuntimeError('native backend profile missing for '+boundary)
            time.sleep(.1)
        if len(found)!=1:raise RuntimeError('duplicate native backend profile')
        native=found[0]
        if native['exit_code']!=0 or native['unfinished_depth']!=0 or native.get('aborted_calls',0)!=0:raise RuntimeError('incomplete/error native profile')
        self_cpu=sum(s['self_backend_cpu_seconds'] for s in native['stages'])
        if self_cpu>native['backend_cpu_seconds']+.01:raise RuntimeError('self CPU exceeds backend total')
        if any(s['self_backend_cpu_seconds']>s['backend_cpu_seconds']+.001 for s in native['stages']):raise RuntimeError('invalid nested CPU accounting')
        if self.stage_mode=='disabled' and native['stages']:raise RuntimeError('disabled counters collected stages')
        if self.stage_mode=='enabled' and not native['stages']:raise RuntimeError('enabled stage coverage missing')
        record['native_stages']=native;self.save_windows()
        print('Native '+phase+' '+str(number)+': backend_cpu='+str(round(native['backend_cpu_seconds'],4))+'s stages='+str(len(native['stages'])),flush=True)

    def exercise(self):
        super().exercise()
        if self.stage_mode!='baseline':
            self.check('every window has one closed successful native profile',len([w for w in self.evidence['windows'] if w.get('native_stages',{}).get('unfinished_depth')==0]),self.windows+8)
        if self.stage_mode=='enabled':
            stages={s['name']:s for s in self.evidence['windows'][-1]['native_stages']['stages']}
            for name in ['csv_row','csv_write_buffer','convert_csv','write_query_result','engine_wait','catalog_load','file_prune','native_table_lock','jsonb_populate_record','metadata_changes','cow_delete_parquet']:
                self.check('native stage measured '+name,stages.get(name,{}).get('calls',0)>0,True)
            self.check('native CSV rows and bytes are observed',stages['csv_row']['amount']>0 and stages['csv_write_buffer']['amount']>0,True)
            self.check('mixed batch still locks file metadata 128 times',stages['catalog_load']['amount'],128)
            self.check('profile also covers final-commit metadata reads',stages['catalog_load']['calls']>=128,True)

if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--windows',type=int,default=8)
    parser.add_argument('--mode',choices=['baseline','disabled','enabled'],default='enabled')
    args=parser.parse_args()
    if not 2<=args.windows<=32:parser.error('windows must be 2..32')
    sys.exit(NativeStages(args.windows,args.mode).run())
