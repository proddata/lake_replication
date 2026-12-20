#!/usr/bin/env python3
"""Selective result-scan stats preserve locks, snapshots, predicates and missing-stat fallback."""
from datetime import datetime,timezone
import os,re,sys
from wal_direct import DirectProbe
from session import Session

class SelectiveStatsProbe(DirectProbe):
    def same(self):
        self.check('scratch mirror equals heap control',self.value('''SELECT NOT EXISTS(
         (TABLE expected EXCEPT ALL TABLE iceberg_mirror.checks) UNION ALL
         (TABLE iceberg_mirror.checks EXCEPT ALL TABLE expected))'''),'t')

    def mutate(self,tail):
        self.sql('BEGIN;'+tail.replace('TARGET','expected')+';'+tail.replace('TARGET','iceberg_mirror.checks')+';COMMIT')
        self.same()

    def exercise(self):
        if os.environ.get('WAL_DIRECT_SELECTIVE_STATS')!='1':raise RuntimeError('selective fixture requires WAL_DIRECT_SELECTIVE_STATS=1')
        self.evidence['scope']=__doc__;self.bootstrap()
        self.sql('''CREATE TABLE expected(id bigint PRIMARY KEY,note text,alt bigint);
         CREATE TABLE iceberg_mirror.checks(id bigint,note text,alt bigint) USING iceberg''')
        for i in range(1,49):self.sql(f"INSERT INTO expected VALUES({i},'value{i}',{i*10});INSERT INTO iceberg_mirror.checks VALUES({i},'value{i}',{i*10})")
        self.same()
        table=self.value("SELECT 'iceberg_mirror.checks'::regclass::oid")
        owner=Session(self.sql_args());started=datetime.now(timezone.utc).isoformat()
        try:
            pid=owner.query('SELECT pg_backend_pid()')[0]
            owner.query("SET lake_direct.stats_trace='on';SET lake_direct.selective_stats='off';BEGIN;UPDATE iceberg_mirror.checks SET note='rolled back' WHERE id=1;ROLLBACK")
            owner.query("SET lake_direct.selective_stats='on';BEGIN;UPDATE iceberg_mirror.checks SET note='rolled back' WHERE id=1;ROLLBACK")
            owner.query("BEGIN;UPDATE iceberg_mirror.checks SET note='rolled back' WHERE id=1 AND note='value1';ROLLBACK")
            owner.query('BEGIN;DELETE FROM iceberg_mirror.checks WHERE true;ROLLBACK')
            # Lock a file unrelated to the ID=1 target. The original all-file
            # FOR UPDATE selection must still own it, despite stats projection.
            far=self.value(f'SELECT max(id) FROM lake_table.files WHERE table_name={table}::oid')
            owner.query("BEGIN;UPDATE iceberg_mirror.checks SET note='held' WHERE id=1")
            blocked=self.sql(f'SELECT id FROM lake_table.files WHERE id={far} FOR UPDATE NOWAIT',required=False)
            self.check('unrelated file row stays locked before pruning',blocked.returncode!=0 and 'could not obtain lock' in blocked.stderr,True)
            owner.query('ROLLBACK')
            self.check('rollback releases unrelated file row lock',self.value(f'SELECT id FROM lake_table.files WHERE id={far} FOR UPDATE NOWAIT'),far)
        finally:owner.close()
        logs=self.command(self.compose+['logs','--no-color','--since',started,'postgres']).stdout
        traces=[]
        for line in logs.splitlines():
            if f'[{pid}]' not in line:continue
            m=re.search(r'lake_selective_stats relation=(\d+) selected_fields=(\d+) rows=(\d+) for_update=(\d+)',line)
            if m and m[1]==table and m[4]=='1':traces.append(tuple(map(int,m.groups()[1:3])))
        self.evidence['scan_traces']=traces
        self.check('trace covers full, one-column, two-column and constant fallback',[n for n,_ in traces[:4]],[0,1,2,0])
        full,one,two,constant=[rows for _,rows in traces[:4]]
        self.check('selected join returns fewer metadata rows',one<two<=full and constant==full,True)
        self.same()
        for statement in [
            "UPDATE TARGET SET note='id only' WHERE id=1",
            "UPDATE TARGET SET note='two filters' WHERE id=2 AND alt=20",
            "UPDATE TARGET SET note='alt only' WHERE alt=30",
            "UPDATE TARGET SET alt=77 WHERE lower(note)='value4'",
            "DELETE FROM TARGET WHERE id=5 OR alt=60",
            "INSERT INTO TARGET VALUES(90,NULL,900)",
            "UPDATE TARGET SET alt=901 WHERE note IS NULL",
            "UPDATE TARGET SET id=91 WHERE id=90",
            "DELETE FROM TARGET WHERE id IN (7,8)"]:
            self.mutate(statement)
        self.sql("""BEGIN;
         INSERT INTO expected VALUES(999,'own writes',9990);INSERT INTO iceberg_mirror.checks VALUES(999,'own writes',9990);
         UPDATE expected SET id=1000,note='changed' WHERE id=999;UPDATE iceberg_mirror.checks SET id=1000,note='changed' WHERE id=999;
         DELETE FROM expected WHERE id=1000;DELETE FROM iceberg_mirror.checks WHERE id=1000;COMMIT""")
        self.same()
        self.sql(f'''DELETE FROM lake_table.data_file_column_stats WHERE table_name={table}::oid AND field_id=(
         SELECT field_id FROM lake_table.field_id_mappings WHERE table_name={table}::oid AND pg_attnum=1 AND parent_field_id IS NULL)''')
        self.mutate("UPDATE TARGET SET note='missing key stats' WHERE id=9")
        self.command(self.sql_args(),input='VACUUM iceberg_mirror.checks',timeout=120);self.same()
        self.mutate("UPDATE TARGET SET note='after compaction' WHERE id=10")
        self.mutate('DELETE FROM TARGET WHERE true')
        # Direct ordinary, grouped dependent mutations, then streamed spill.
        self.sql("BEGIN;INSERT INTO a VALUES(1,'first',NULL);INSERT INTO b VALUES(1,'first');COMMIT")
        self.publish()
        self.sql("BEGIN;UPDATE a SET id=2 WHERE id=1;UPDATE a SET note='again' WHERE id=2;DELETE FROM b;INSERT INTO b VALUES(2,'new');COMMIT")
        self.publish()
        self.sql("INSERT INTO a SELECT i,repeat('streamed',100),jsonb_build_object('i',i) FROM generate_series(100,2099)i")
        self.command(self.worker(LAKE_DIRECT_STREAMING='1',LAKE_DIRECT_CHUNK_BYTES='65536'),timeout=180)
        self.equal();self.journal_empty()
        self.check('streamed replay uses several chunks',int(self.value('SELECT last_large_chunks FROM lake_direct.stream'))>1,True)

if __name__=='__main__':sys.exit(SelectiveStatsProbe().run())
