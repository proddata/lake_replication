#!/usr/bin/env python3
"""Experimental projection of result-scan statistics; no metadata/lock cache."""
import hashlib,json,re,subprocess
from pathlib import Path
base=Path('/opt/pg_lake/pg_lake_table/src/fdw')
expected={'snapshot.c':'39c2f3e4eadfa0b339cc871f8b57a489ae5f35ca5a0c3261c0fff95b77b5f080',
 'data_file_pruning.c':'91afd9dfeec1693cd3cb0622f04dff5015d465f14a4901ed1db7a1ba33169ecb',
 'data_files_catalog.c':'af8189311e0db7e5bc6f94770ea75db1dcad1145c1379696d111f88b21b02538'}
source={}
for name,digest in expected.items():
 raw=(base/name).read_bytes()
 if hashlib.sha256(raw).hexdigest()!=digest:raise RuntimeError('unsupported native source '+name)
 source[name]=raw.decode()
# Reuse the native pruner's expression walker. Restrict this experiment to
# scalar, ordinary attributes; unfamiliar shapes retain the original full load.
source['data_file_pruning.c']+='''
List *LakeDirectPruningStatsFields(Oid relationId, List *restrictions)
{
 List *vars=ColumnsUsedInRestrictions(relationId,restrictions);
 List *attributes=NIL, *ids=NIL;
 if (vars==NIL || list_length(vars)>32) return NIL;
 foreach_ptr(Var,var,vars) {
  if (var->varattno<=0 || var->varlevelsup!=0) return NIL;
  switch (var->vartype) {
   case BOOLOID: case INT2OID: case INT4OID: case INT8OID:
   case FLOAT4OID: case FLOAT8OID: case NUMERICOID:
   case TEXTOID: case VARCHAROID: case BPCHAROID: case BYTEAOID:
   case DATEOID: case TIMESTAMPOID: case TIMESTAMPTZOID:
   case UUIDOID: case JSONBOID: break;
   default: return NIL;
  }
  attributes=list_append_unique_int(attributes,var->varattno);
 }
 List *fields=GetRegisteredFieldForAttributes(relationId,attributes);
 if (list_length(fields)!=list_length(attributes)) return NIL;
 foreach_ptr(DataFileSchemaField,field,fields) {
  if (field->id<=0) return NIL;
  ids=list_append_unique_int(ids,field->id);
 }
 return ids;
}
'''
s=source['data_files_catalog.c']
match=re.search(r'HTAB \*\nGetTableDataFilesHashFromCatalog\(([^;{}]+)\)\n\{',s)
if not match:raise RuntimeError('catalog function shape changed')
params=match[1]
internal='LakeDirectCatalogFiles'
prototype='static HTAB *'+internal+'('+params+', List *selectedStats);\n'
s=s[:match.start()]+s[match.start():].replace('GetTableDataFilesHashFromCatalog('+params+')',internal+'('+params+', List *selectedStats)',1)
s=s.replace('/* global hook override */',prototype+'\n/* global hook override */',1)
# Append the selection to the inner statistics join, leaving f's original
# FOR UPDATE subquery and both outer joins intact, including files with no stats.
old='"                       AND NOT a.attisdropped)"\n\t\t\t\t\t\t\t   ") sma USING (table_name, path)");'
new='''"                       AND NOT a.attisdropped");
 if (selectedStats != NIL)
  appendStringInfoString(&metadataQuery," AND s.field_id OPERATOR(pg_catalog.=) ANY($2)");
 appendStringInfoString(&metadataQuery,")) sma USING (table_name, path)");'''
if s.count(old)!=1:raise RuntimeError('statistics join shape changed')
s=s.replace('if (!skipColumnStats)\n\t\tappendStringInfoString(&metadataQuery,\n\t\t\t\t\t\t\t   "LEFT JOIN ("','if (!skipColumnStats)\n {\n\t\tappendStringInfoString(&metadataQuery,\n\t\t\t\t\t\t\t   "LEFT JOIN ("',1)
s=s.replace(old,new+'\n }',1)
start=s.index('\n'+internal+'(');end=s.index('\n\n/*\n * GetTableDataFilesByPathHashFromCatalog',start)
f=s[start:end]
f=f.replace('DECLARE_SPI_ARGS(1);',"const int spiArgCount = selectedStats == NIL ? 1 : 2; Oid spiArgTypes[2]; Datum spiArgValues[2]; char spiArgNulls[2] = {' ', ' '};",1)
f=f.replace('SPI_ARG_VALUE(1, OIDOID, relationId, false);','''SPI_ARG_VALUE(1, OIDOID, relationId, false);
 if (selectedStats != NIL) {
  int count=list_length(selectedStats), index=0;
  Datum *values=palloc(sizeof(Datum)*count);
  foreach_int(id,selectedStats) values[index++]=Int64GetDatum(id);
  SPI_ARG_VALUE(2,INT8ARRAYOID,MakeArrayFromDatums(values,NULL,count,INT8OID),false);
 }''',1)
f=f.replace('\n\tfor (int rowIndex = 0; rowIndex < SPI_processed; rowIndex++)','''
 const char *trace=GetConfigOptionByName("lake_direct.stats_trace",NULL,true);
 if (trace && strcmp(trace,"on")==0)
  elog(LOG,"lake_selective_stats relation=%u selected_fields=%d rows=%llu for_update=%d",
   relationId,list_length(selectedStats),(unsigned long long)SPI_processed,forUpdate);
\tfor (int rowIndex = 0; rowIndex < SPI_processed; rowIndex++)''',1)
s=s[:start]+f+s[end:]
s+='''
HTAB *GetTableDataFilesHashFromCatalog('''+params+''')
{
 return LakeDirectCatalogFiles(relationId,dataOnly,newFilesOnly,forUpdate,orderBy,snapshot,partitionTransforms,skipColumnStats,NIL);
}
extern List *LakeDirectPruningStatsFields(Oid relationId,List *restrictions);
List *LakeDirectRestrictedFiles(Oid relationId,Snapshot snapshot,List *restrictions)
{
 List *selected=LakeDirectPruningStatsFields(relationId,restrictions);
 HTAB *files=LakeDirectCatalogFiles(relationId,true,false,true,NULL,snapshot,AllPartitionTransformList(relationId),false,selected);
 return TableDataFileHashToList(files);
}
'''
s=s.replace('#include "utils/snapmgr.h"','#include "utils/snapmgr.h"\n#include "utils/guc.h"',1)
source['data_files_catalog.c']=s
s=source['snapshot.c'].replace('#include "miscadmin.h"','#include "miscadmin.h"\n#include "utils/guc.h"\n#include "utils/snapmgr.h"\nextern List *LakeDirectRestrictedFiles(Oid relationId,Snapshot snapshot,List *restrictions);',1)
old='''List\t   *dataFiles =
\t\t\tGetTableDataFilesFromCatalog(relationId, dataOnly, newFilesOnly,
\t\t\t\t\t\t\t\t\t\t isResultRelation, NULL, snapshot);'''
new='''const char *selection=GetConfigOptionByName("lake_direct.selective_stats",NULL,true);
        bool selective = selection && strcmp(selection,"on")==0 && isResultRelation && IsInternalIcebergTable(relationId);
        List *dataFiles = selective
            ? LakeDirectRestrictedFiles(relationId,snapshot,baseRestrictInfoList)
            : GetTableDataFilesFromCatalog(relationId,dataOnly,newFilesOnly,isResultRelation,NULL,snapshot);'''
if s.count(old)!=1:raise RuntimeError('snapshot loader shape changed')
source['snapshot.c']=s.replace(old,new,1)
record=dict(experimental=True,scope='Opt-in result scans load statistics only for native-pruner referenced scalar columns. Fresh snapshots and complete original file-row locks retained. Unknown shapes fall back to all statistics.',sources={})
for name,s in source.items():
 (base/name).write_text(s);record['sources']['pg_lake_table/src/fdw/'+name]=dict(before=expected[name],after=hashlib.sha256(s.encode()).hexdigest())
lib=Path(subprocess.check_output(['/usr/bin/pg_config','--pkglibdir'],text=True).strip())/'pg_lake_table.so'
record['library_before_sha256']=hashlib.sha256(lib.read_bytes()).hexdigest()
subprocess.run(['make','-C','/opt/pg_lake/pg_lake_table','-j2','pg_lake_table.so','with_llvm=no','PG_CONFIG=/usr/bin/pg_config'],check=True)
lib.write_bytes(Path('/opt/pg_lake/pg_lake_table/pg_lake_table.so').read_bytes())
record['library_after_sha256']=hashlib.sha256(lib.read_bytes()).hexdigest()
Path('/usr/share/pg_lake/lake-direct-selective-stats.json').write_text(json.dumps(record,indent=2)+'\n')
