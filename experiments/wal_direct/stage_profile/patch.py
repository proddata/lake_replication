#!/usr/bin/env python3
"""Pinned, opt-in wrappers measuring backend CPU and elapsed native stage time."""
import hashlib
import json
from pathlib import Path
import re
import subprocess

base=Path('/opt/pg_lake')
expected={
 'pg_lake_engine/src/csv/csv_writer.c':'b8b0e5b25f8a834f91b0a9c1f04251d0db5501d1bc1aa3800c6f95d2285e32fd',
 'pg_lake_engine/src/pgduck/write_data.c':'e6755f6ace2677f72fe980097b105f2bbbc81f0fe7aae37baa168a68083d8e0f',
 'pg_lake_engine/src/pgduck/delete_data.c':'987436fcbb7ede101d91f49dff33d6fb127c77f674f611d28891dd69f6c5ef73',
 'pg_lake_engine/src/pgduck/client.c':'b30e282673294742c6ffea45d1fcc2600c5ba64ac4399b2ec061e4292d96a3ea',
 'pg_lake_table/src/fdw/data_files_catalog.c':'af8189311e0db7e5bc6f94770ea75db1dcad1145c1379696d111f88b21b02538',
 'pg_lake_table/src/fdw/data_file_pruning.c':'91afd9dfeec1693cd3cb0622f04dff5015d465f14a4901ed1db7a1ba33169ecb',
}
prelock=json.loads(Path('/usr/share/pg_lake/lake-direct-prelock-prototype.json').read_text())
expected['pg_lake_table/src/fdw/writable_table.c']=prelock['source_after_sha256']
selective_marker=Path('/usr/share/pg_lake/lake-direct-selective-stats.json')
if selective_marker.exists():
 selective=json.loads(selective_marker.read_text())
 for name in ('pg_lake_table/src/fdw/data_files_catalog.c','pg_lake_table/src/fdw/data_file_pruning.c'):
  identity=selective['sources'][name]
  if identity['before']!=expected[name]:raise RuntimeError('unsupported selective statistics origin: '+name)
  expected[name]=identity['after']
functions={
 'pg_lake_engine/src/csv/csv_writer.c': [('CopyOneRowTo',0,'1'),('CopySendEndOfRow',1,'cstate->fe_msgbuf->len'),('copy_dest_startup',2,'0'),('copy_dest_shutdown',3,'0')],
 'pg_lake_engine/src/pgduck/write_data.c':[('ConvertCSVFileTo',4,'0'),('WriteQueryResultTo',5,'0')],
 'pg_lake_engine/src/pgduck/delete_data.c':[('PerformDeleteFromParquet',16,'0')],
 'pg_lake_engine/src/pgduck/client.c':[('ExecuteQueryOnPGDuckConnection',6,'0'),('WaitForResult',7,'0'),('GetPGDuckConnection',14,'0'),('SendQueryToPGDuck',15,'0')],
 'pg_lake_table/src/fdw/data_files_catalog.c':[('GetTableDataFilesHashFromCatalog',8,'forUpdate ? 1 : 0')],
 'pg_lake_table/src/fdw/data_file_pruning.c':[('PruneDataFiles',9,'0')],
 'pg_lake_table/src/fdw/writable_table.c':[('PrepareCSVInsertion',10,'rowCount'),('ApplyDataFileModifications',11,'0'),('LockTableForUpdate',12,'0'),('PrepareToAddQueryResultToTable',13,'0'),('ApplyMetadataChanges',17,'0'),('ApplyInsertFile',18,'0'),('ApplyDeleteFile',19,'0')],
}
if selective_marker.exists():
 # Both selective mutation scans and ordinary catalog reads call this implementation.
 functions['pg_lake_table/src/fdw/data_files_catalog.c']=[
  ('LakeDirectCatalogFiles',8,'0')]
record=dict(diagnostic_only=True,scope='Private opt-in native stage wall/process-CPU timers; original function signatures and results preserved',sources={},libraries={})
for name,entries in functions.items():
 p=base/name;raw=p.read_bytes();digest=hashlib.sha256(raw).hexdigest()
 if digest!=expected[name]:raise RuntimeError('unsupported native source: '+name)
 s=raw.decode();s=s.replace('#include "postgres.h"','#include "postgres.h"\n#include "/opt/lake-native-profile/profile.h"',1)
 for function,metric,amount in entries:
  pattern=r'(?m)^((?:static )?[A-Za-z_][A-Za-z0-9_ \t*]*)\n'+function+r'\(([^;{}]+)\)\n\{'
  matches=list(re.finditer(pattern,s))
  if len(matches)!=1:raise RuntimeError('unexpected definition '+function)
  match=matches[0];ret,params=match[1],match[2]
  clean=re.sub(r'/\*.*?\*/','',params,flags=re.S)
  names=[re.search(r'([A-Za-z_][A-Za-z0-9_]*)\s*$',arg).group(1) for arg in clean.split(',')] if clean.strip()!='void' else []
  call='LnpOriginal'+function+'('+','.join(names)+')'
  is_void=ret.replace('static','').strip()=='void'
  direct=(call+'; return;') if is_void else ('return '+call+';')
  invocation=(call+';') if is_void else (ret.replace('static','').strip()+' value = '+call+';')
  tail='' if is_void else 'return value;'
  wrapper=f'\n{ret}\n{function}({params})\n{{\n if (!LnpEnabled) {{ {direct} }}\n LnpMark mark=LnpEnter(); uint64 amount={amount};\n {invocation}\n LnpLeave(mark,{metric},amount); {tail}\n}}\n'
  if metric==1:
   wrapper=wrapper.replace('uint64 amount=cstate->fe_msgbuf->len;', 'uint64 beforeBytes=cstate->bytes_processed;').replace('LnpLeave(mark,1,amount);','LnpLeave(mark,1,cstate->bytes_processed-beforeBytes);')
  if function=='LakeDirectCatalogFiles':
   wrapper=wrapper.replace('LnpLeave(mark,8,amount);','LnpLeave(mark,8,hash_get_num_entries(value));')
  prototype=match[0][:-2]+';\n'
  s=s[:match.start()]+prototype+match[0].replace(function+'(','LnpOriginal'+function+'(',1)+s[match.end():]+wrapper
 if name.endswith('/csv_writer.c'):s+='\n'+Path('/opt/lake-native-profile/registry.c').read_text()
 p.write_text(s);record['sources'][name]=dict(before=digest,after=hashlib.sha256(p.read_bytes()).hexdigest())
pg_config='/usr/bin/pg_config';lib=Path(subprocess.check_output([pg_config,'--pkglibdir'],text=True).strip())
for module in ['pg_lake_engine','pg_lake_table']:
 dest=lib/(module+'.so');before=hashlib.sha256(dest.read_bytes()).hexdigest()
 subprocess.run(['make','-C',str(base/module),'-j2',module+'.so','with_llvm=no','PG_CONFIG='+pg_config],check=True)
 dest.write_bytes((base/module/(module+'.so')).read_bytes())
 record['libraries'][module]=dict(before=before,after=hashlib.sha256(dest.read_bytes()).hexdigest())
Path('/usr/share/pg_lake/lake-direct-stage-profile.json').write_text(json.dumps(record,indent=2)+'\n')
