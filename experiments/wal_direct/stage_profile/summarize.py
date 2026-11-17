#!/usr/bin/env python3
"""Summarize matched native-stage fixture results without retaining raw dumps."""
import argparse
import hashlib
import json
from pathlib import Path
import statistics

PHASES=('before_compaction','after_compaction')
GROUPS={
 'catalog_load':{'catalog_load'},
 'file_prune':{'file_prune'},
 'metadata_changes':{'metadata_changes'},
 'csv_serialization':{'csv_row','csv_write_buffer','csv_startup','csv_shutdown'},
 'json_conversion':{'jsonb_populate_record'},
}
def median(values):return statistics.median(values)
def extent(values):return dict(median=median(values),minimum=min(values),maximum=max(values))
def summarize(paths):
 runs=[]
 for path in paths:
  raw=path.read_bytes();d=json.loads(raw)
  if d['status']!='passed' or d['cleanup_returncode']!=0 or not all(c['passed'] for c in d['checks']):
   raise ValueError('unaccepted fixture '+str(path))
  phases={}
  for phase in PHASES:
   ws=[w for w in d['windows'] if w['phase']==phase]
   result=dict(windows=len(ws),worker_wall_seconds=median(w['worker_wall_seconds'] for w in ws),
    apply_seconds=median(w['worker_phases_ms']['apply']/1000 for w in ws),
    commit_seconds=median(w['worker_phases_ms']['commit']/1000 for w in ws),
    cgroup_cpu_seconds={service:median(w['cpu_seconds'][service] for w in ws) for service in ['postgres','pgduck']},
    total_cgroup_cpu_seconds=median(sum(w['cpu_seconds'].values()) for w in ws))
   if d['stage_mode']!='baseline':
    ns=[w['native_stages'] for w in ws];total=sum(n['backend_cpu_seconds'] for n in ns)
    if any(n['unfinished_depth'] or n['exit_code'] or n['aborted_calls'] for n in ns):raise ValueError('incomplete native counters')
    result['backend_cpu_seconds']=median(n['backend_cpu_seconds'] for n in ns)
    if d['stage_mode']=='enabled':
     names=sorted({s['name'] for n in ns for s in n['stages']})
     result['stages']={name:{field:median(next(s[field] for s in n['stages'] if s['name']==name) for n in ns)
       for field in ['calls','amount','backend_cpu_seconds','self_backend_cpu_seconds','wall_seconds','self_wall_seconds']} for name in names}
     result['backend_cpu_share_percent']={key:100*sum(s['self_backend_cpu_seconds'] for n in ns for s in n['stages'] if s['name'] in nameset)/total for key,nameset in GROUPS.items()}
     result['backend_cpu_share_percent']['unattributed']=100*(total-sum(s['self_backend_cpu_seconds'] for n in ns for s in n['stages']))/total
   phases[phase]=result
  marker=d['stage_runtime']
  runs.append(dict(raw_result_path=str(path.resolve()),raw_result_sha256=hashlib.sha256(raw).hexdigest(),
   mode=d['stage_mode'],checks=len(d['checks']),source_commit=d['source_commit'],
   worktree_diff_sha256=d['tracked_worktree_diff_sha256'],images=d['images'],
   native_libraries=marker['libraries'],diagnostic_sources=marker['marker']['sources'] if marker['marker'] else None,
   phase_results=phases))
 modes={mode:[r for r in runs if r['mode']==mode] for mode in ['baseline','disabled','enabled']}
 if any(len(rs)!=3 for rs in modes.values()):raise ValueError('three fixtures per mode required')
 summary={}
 for phase in PHASES:
  per_mode={mode:{metric:extent([r['phase_results'][phase][metric] for r in rs])
    for metric in ['worker_wall_seconds','total_cgroup_cpu_seconds']} for mode,rs in modes.items()}
  shares={key:extent([r['phase_results'][phase]['backend_cpu_share_percent'][key] for r in modes['enabled']]) for key in [*GROUPS,'unattributed']}
  paired={}
  for candidate,control in [('disabled','baseline'),('enabled','disabled'),('enabled','baseline')]:
   # Inputs retain chronological rotated rounds; relative ordering within each mode is its round order.
   paired[candidate+'_vs_'+control]={metric:extent([100*(a['phase_results'][phase][metric]/b['phase_results'][phase][metric]-1)
      for a,b in zip(modes[candidate],modes[control])]) for metric in ['worker_wall_seconds','total_cgroup_cpu_seconds']}
  stages={name:{field:extent([r['phase_results'][phase]['stages'][name][field] for r in modes['enabled']])
    for field in ['calls','amount','self_backend_cpu_seconds','wall_seconds','self_wall_seconds']}
    for name in modes['enabled'][0]['phase_results'][phase]['stages']}
  summary[phase]=dict(mode_results=per_mode,backend_cpu_share_percent=shares,paired_change_percent=paired,stages=stages)
 # Retain per-run outcomes/core metrics, while deduplicating runtime provenance
 # and keeping full per-window/per-stage records in the raw archive.
 runtimes={}
 for run in runs:
  runtime='baseline' if run['mode']=='baseline' else 'diagnostic'
  identity={key:run.pop(key) for key in ['images','native_libraries','diagnostic_sources']}
  if runtime in runtimes and runtimes[runtime]!=identity:
   raise ValueError('runtime identity changed between repetitions')
  runtimes[runtime]=identity;run['runtime']=runtime
  for phase in PHASES:
   run['phase_results'][phase].pop('stages',None)
 for phase in PHASES:
  for stage in summary[phase]['stages'].values():
   for key in list(stage):stage[key]=stage[key]['median']
 return dict(runtimes=runtimes,scope='Native stage process-CPU and wall profiling of coordinated direct publication',
  repetitions_per_mode=3,matched_runs=runs,summary=summary,
  checks=sum(r['checks'] for r in runs),
  limits=['Local ARM64 fixed prequeued 32-transaction batches; two narrow columns, 256-byte text, mixed INSERT/UPDATE/DELETE.',
   'Native autovacuum disabled, manual compaction intervention; not a sustained offered-load qualification.',
   'Self stage CPU shares use the publishing PostgreSQL backend, not all PostgreSQL/engine cgroup CPU.',
   'Engine CSV parsing, Parquet encoding and object-store work remain combined; wall minus CPU is not isolated storage waiting.',
   'Diagnostic wrappers add overhead; retain baseline and disabled comparisons. No throughput or production claim.'])
if __name__=='__main__':
 parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('results',nargs='+',type=Path);parser.add_argument('--output',required=True,type=Path);args=parser.parse_args()
 args.output.write_text(json.dumps(summarize(args.results),indent=2)+'\n')
