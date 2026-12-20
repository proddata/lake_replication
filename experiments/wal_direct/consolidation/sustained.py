#!/usr/bin/env python3
"""Paced 8/s direct WAL trial on seeded mirrors with a reader and scheduled VACUUM."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import hashlib
import json
import math
import subprocess
import sys
import threading
import time

from aged import Aged
from wal_check import HERE, workload
from session import Session


# Use one WAL position for all byte distances in this sample. Retention is the
# distance to restart_lsn, not on-disk usage or the backlog of this publication.
PROGRESS = """WITH pos AS MATERIALIZED (SELECT pg_current_wal_insert_lsn() AS lsn)
SELECT json_build_object('commits',s.commits,'publications',s.publications,
  'published_lsn',s.published_lsn,'feedback_lsn',r.confirmed_flush_lsn,
  'wal_bytes',pg_wal_lsn_diff(pos.lsn,'0/0'),
  'retained_bytes',pg_wal_lsn_diff(pos.lsn,r.restart_lsn),
  'files',(SELECT count(*) FROM lake_table.files WHERE table_name IN
     ('iceberg_mirror.a'::regclass,'iceberg_mirror.b'::regclass)))
FROM lake_direct.stream s JOIN pg_replication_slots r USING(slot_name) CROSS JOIN pos"""


class Sustained(Aged):
    def __init__(self, mode, seconds, bounded):
        super().__init__(mode, True)
        self.bounded = bounded
        self.total = seconds * 8
        self.sent = 0
        self.evidence.update(seconds=seconds, target_tps=8, bounded=bounded,
                             drain_limit_seconds=90, vacuum=[], sample_interval_seconds=1,
                             vacuum_interval_seconds=20, first_vacuum_seconds=5)

    def bootstrap(self):
        super().bootstrap()
        self.evidence['scope'] = __doc__
        if self.bounded:
            from bounded import bounded_sql
            overlay = bounded_sql((HERE / 'fold.sql').read_bytes())
            self.evidence['bounded_sql_sha256'] = hashlib.sha256(overlay.encode()).hexdigest()
            self.sql(overlay)

    def vacuum(self, stop):
        # Repeat the aged fixture's first VACUUM at 20-second intervals. Skip
        # missed ticks when the previous pair takes longer than one period.
        due = self.start + 5
        while not stop.wait(max(0, due-time.monotonic())):
            for table in 'ab':
                before = time.monotonic()
                self.sql(f'VACUUM iceberg_mirror.{table}')
                self.evidence['vacuum'].append([table, before-self.start, time.monotonic()-before])
            while due <= time.monotonic():
                due += 20

    def sample(self, session):
        sent = self.sent
        row = json.loads(session.query(PROGRESS)[0])
        if row['retained_bytes'] is None:
            raise RuntimeError('slot lost its restart position')
        row.update(seconds=time.monotonic()-self.start, sent=sent,
                   queue=max(0, sent-row['commits']))
        return row

    def observe(self, stop, session):
        with (self.output/'progress.jsonl').open('w') as timeline:
            while True:
                row = self.sample(session)
                print(json.dumps(row), file=timeline, flush=True)
                self.evidence.update(last_sample=row,
                    peak_queue=max(row['queue'],self.evidence.get('peak_queue',0)),
                    peak_files=max(row['files'],self.evidence.get('peak_files',0)),
                    peak_retained_bytes=max(row['retained_bytes'],self.evidence.get('peak_retained_bytes',0)))
                if stop.wait(1):
                    return

    def offer(self, session, tasks, process):
        latencies = []
        with (self.output/'source.jsonl').open('w') as timeline:
            for stmt in workload(self.total):
                if stmt == 'BEGIN;':
                    tx = []
                tx.append(stmt)
                if stmt != 'COMMIT;':
                    continue
                for task in tasks:
                    if task.done():
                        task.result()
                if process.poll() is not None:
                    raise RuntimeError('worker exited before source finished')
                time.sleep(max(0, self.start+self.sent/8-time.monotonic()))
                before = time.monotonic()
                session.query(' '.join(tx))
                done = time.monotonic()
                self.sent += 1
                latencies.append((done-before)*1000)
                print(json.dumps([self.sent,done-self.start,latencies[-1]]),file=timeline)
        self.evidence.update(source_seconds=done-self.start,
                             client_p99_ms=sorted(latencies)[math.ceil(.99*self.total)-1])
        return done

    def measure(self, process, source, monitor):
        stop = threading.Event()
        self.start = time.monotonic()
        baseline = self.sample(monitor)
        self.evidence['baseline'] = baseline
        with ThreadPoolExecutor(3) as pool:
            tasks = [pool.submit(self.readers,stop), pool.submit(self.vacuum,stop),
                     pool.submit(self.observe,stop,monitor)]
            try:
                done = self.offer(source,tasks,process)
                try:
                    process.wait(timeout=90)
                except subprocess.TimeoutExpired as error:
                    raise RuntimeError('90-second drain deadline exceeded') from error
                self.evidence['drain_seconds'] = time.monotonic()-done
            finally:
                stop.set()
            for task in tasks:
                task.result()
        final = self.sample(monitor)
        self.evidence.update(final=final, files_after=final['files'],
                             generated_wal_bytes=final['wal_bytes']-baseline['wal_bytes'])

    def paced_run(self):
        process, log, _ = self.background('sustained',self.total,60000)
        try:
            self.wait("SELECT active FROM pg_replication_slots WHERE slot_name='wal_direct_slot'", 't')
            with closing(Session(self.sql_args())) as source, closing(Session(self.sql_args())) as monitor:
                self.measure(process, source, monitor)
            self.finish(process, log)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
            log.close()
            reads = self.evidence.pop('reads', [])
            (self.output/'reads.json').write_text(json.dumps(reads))
            self.evidence.update(read_count=len(reads),split_reads=sum(r != ['t'] for _,r in reads))
        self.equal()
        self.check('all original commits and windows',self.counts(),(self.total,self.total//32))
        self.check('feedback caught up',self.feedback(),self.state())
        self.journal_empty()
        self.check('maintenance ran',len(self.evidence['vacuum']) >= 2,True)
        self.check('reader active in second half',any(self.total/16 < t < self.total/8 for t,_ in reads),True)
        self.check('no split reads',self.evidence['split_reads'],0)
        self.sql("SELECT pg_drop_replication_slot('wal_direct_slot')")


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mode',required=True,choices=['ordered','grouped'])
    parser.add_argument('--seconds',type=int,default=900)
    parser.add_argument('--bounded',action='store_true')
    args = parser.parse_args()
    if not 24 <= args.seconds <= 900 or args.seconds % 4:
        parser.error('use 24..900 seconds divisible by 4 for complete windows')
    if args.bounded and args.mode != 'grouped':
        parser.error('--bounded requires --mode grouped')
    sys.exit(Sustained(args.mode,args.seconds,args.bounded).run())
