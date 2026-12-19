#!/usr/bin/env python3
"""Fixed aged mirrors with paced WAL, a concurrent reader and scheduled native VACUUM."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import math
import sys
import threading
import time

from wal_check import HERE, WalComparison, workload
from check import mixed_batch
from session import Session
from wal_direct import enable_prelock
from wal_direct_selective_repeat import READ_QUERY


class Aged(WalComparison):
    def before_slot(self):
        enable_prelock(self)
        self.check('coordinated reader image', self.evidence.get('statement_snapshot'), True)
        if self.mode == 'ordered':
            self.sql((HERE / 'fold.sql').read_text())  # diagnostic only
        for t in 'ab':
            self.sql(f"ALTER FOREIGN TABLE iceberg_mirror.{t} OPTIONS(ADD autovacuum_enabled 'false')")
        self.diagnostic('fresh')
        # Disjoint negative keys. Independent commits create a reproducible file population.
        for t in 'ab':
            self.sql(f"INSERT INTO {t} SELECT -i,md5(i::text) FROM generate_series(1,128000) i")
            self.sql('\n'.join(f'INSERT INTO iceberg_mirror.{t} SELECT * FROM {t} '
                               f'WHERE id BETWEEN {-i-1000} AND {-i-1};' for i in range(0,128000,1000)))
        self.check('matched initial file population', self.files(), 258)
        self.diagnostic('aged')

    def diagnostic(self, label):
        oids = {i: int(self.value(f"SELECT '{t}'::regclass::oid")) for i,t in enumerate('ab',1)}
        rows = [dict(c, remote_relation_id=oids[c['remote_relation_id']])
                for tx in mixed_batch()['transactions'] for c in tx['changes']]
        payload = json.dumps(rows)
        # Measure fold + both initial-count joins under the normal native locks, no DML.
        result = self.sql(f"""BEGIN;
            SELECT lake_direct.apply_payload('[]');
            CREATE TEMP TABLE measurements(ms float8);
            DO $$ DECLARE started timestamptz; batch jsonb := '{payload}'; BEGIN
              FOR i IN 1..4 LOOP
                started := clock_timestamp();
                IF jsonb_array_length(lake_direct.fold_changes(batch,true)) <> 198 THEN
                    RAISE EXCEPTION 'wrong folded length';
                END IF;
                INSERT INTO measurements VALUES (1000*extract(epoch FROM clock_timestamp()-started));
              END LOOP;
            END $$;
            SELECT json_agg(ms) FROM measurements;
            ROLLBACK;""")
        self.evidence[label+'_fold_ms'] = json.loads(result.stdout.strip().splitlines()[-1])

    def readers(self, stop):
        session = Session(self.sql_args())
        reads = self.evidence['reads'] = []
        try:
            while not stop.is_set():
                result = session.query(READ_QUERY)
                reads.append([round(time.monotonic()-self.start,3), result])
                stop.wait(.15)
        finally:
            session.close()

    def vacuum(self, stop):
        if stop.wait(5):
            raise RuntimeError('source stopped before scheduled maintenance')
        events = self.evidence['vacuum'] = []
        for t in 'ab':
            then = time.monotonic()
            self.sql(f'VACUUM iceberg_mirror.{t}')
            events.append([t, then-self.start, time.monotonic()-then])

    def paced_run(self):
        source = Session(self.sql_args())
        stop = threading.Event()
        process, log, path = self.background('aged',128,60000)
        try:
            self.wait("SELECT active FROM pg_replication_slots WHERE slot_name='wal_direct_slot'", 't')
            self.start = time.monotonic()
            with ThreadPoolExecutor(2) as pool:
                reader = pool.submit(self.readers, stop)
                maintenance = pool.submit(self.vacuum, stop)
                try:
                    elapsed = []
                    for stmt in workload(128):
                        if stmt == 'BEGIN;':
                            tx = []
                        tx.append(stmt)
                        if stmt == 'COMMIT;':
                            time.sleep(max(0, self.start + len(elapsed)/8 - time.monotonic()))
                            before = time.monotonic()
                            source.query(' '.join(tx))
                            elapsed.append(1000*(time.monotonic()-before))
                    done = time.monotonic()
                    self.evidence.update(source_seconds=done-self.start,
                                         client_p99_ms=sorted(elapsed)[math.ceil(.99*128)-1])
                    process.wait(timeout=90)
                    self.evidence['drain_seconds'] = time.monotonic()-done
                    self.finish(process,log)
                finally:
                    stop.set()
                reader.result()
                maintenance.result()
        finally:
            stop.set()
            source.close()
            if process.poll() is None:
                process.kill()
                process.wait()
            log.close()
        reads = self.evidence['reads']
        self.evidence.update(files_after=self.files(), feedback_lsn=self.feedback(), published_lsn=self.state(),
                             split_reads=sum(r != ['t'] for _,r in reads), read_count=len(reads))
        (self.output/'reads.json').write_text(json.dumps(self.evidence.pop('reads')))
        self.equal()
        self.check('four publications',self.counts(),(128,4))
        self.check('feedback caught up',self.feedback(),self.state())
        self.journal_empty()
        self.check('reader spanned publication',any(5 < t < 15 for t,_ in reads),True)
        self.check('no split reads',self.evidence['split_reads'],0)
        self.sql("SELECT pg_drop_replication_slot('wal_direct_slot')")

    def exercise(self):
        self.evidence['scope'] = __doc__
        super().exercise()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('modes', nargs='+', choices=['ordered','grouped'])
    sys.exit(max(Aged(mode,True).run() for mode in parser.parse_args().modes))
