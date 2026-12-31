#!/usr/bin/env python3
"""Installed cross-table nullable appends with active CDC and a DDL deadlock."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
import sys

from managed_native import ManagedNative
from managed_schema_contention import SchemaContention
from session import Session


class SchemaActive(SchemaContention):
    def native_equal(self):
        for table in ('native_source', 'native_peer'):
            self.wait(f"""SELECT NOT EXISTS (
                (TABLE {table} EXCEPT ALL TABLE native_mirror.{table})
                UNION ALL
                (TABLE native_mirror.{table} EXCEPT ALL TABLE {table}))""", 't')

    def exercise(self):
        self.step('install the fresh bundle', self.install)
        self.step('start an explicit journaled subscription', self.setup)
        self.sql("""
            CREATE ROLE schema_owner;
            CREATE TABLE native_source (id bigint PRIMARY KEY, note text);
            CREATE TABLE native_peer (id bigint PRIMARY KEY, note text);
            ALTER TABLE native_source OWNER TO schema_owner;
            ALTER TABLE native_peer OWNER TO schema_owner;
            INSERT INTO native_source VALUES (1,'source snapshot'), (2,'delete later');
            INSERT INTO native_peer VALUES (1,'peer snapshot');
            CREATE PUBLICATION managed_native_pub FOR TABLE native_source,native_peer;
            GRANT SELECT ON native_source,native_peer TO local_source;
            CREATE ROLE native_worker LOGIN;
            GRANT SELECT ON native_source,native_peer TO native_worker;
        """)
        credentials = '\n'.join(('LAKE_SOURCE_USER=local_source',
                                  'LAKE_DESTINATION_USER=native_worker',
                                  'LAKE_SOURCE_TLS_MODE=disable',
                                  'LAKE_DESTINATION_TLS_MODE=disable', ''))
        self.command(self.compose + ['exec', '-T', '-u', 'postgres', 'postgres', 'sh', '-ec',
                                    'umask 077; cat > /tmp/managed-native.env'], input=credentials)
        self.sql(f"""
            CREATE SUBSCRIPTION managed_native CONNECTION
              'host=127.0.0.1 port=5432 dbname=capture user=local_source sslmode=disable'
              PUBLICATION managed_native_pub
              WITH (lake_target='iceberg', {self.native_options}
                    lake_native_worker='native_worker',
                    lake_target_schema='native_mirror',
                    lake_credential_file='/tmp/managed-native.env');
        """)
        subscription = int(self.value("SELECT subscription_id FROM lake_replication.subscriptions "
                                      "WHERE subscription_name='managed_native'"))
        self.step('initial snapshot matches both heaps', self.native_equal)
        self.wait("SELECT active FROM pg_replication_slots WHERE slot_name='managed_native'", 't')
        self.wait_feedback(subscription)
        self.evidence['scope'] = __doc__
        self.evidence['unqualified'].extend(['sustained concurrent migrations', 'external object cleanup'])
        self.step('publish old and new tuple shapes through active DDL',
                  lambda: self.active_publication(subscription))
        self.step('recover an opposite-order cross-table deadlock',
                  lambda: self.opposite_order(subscription))
        self.verify_monitor('ok', 0)
        self.step('drop native and preserve both mirrors',
                  lambda: ManagedNative.drop_and_verify(self, subscription))
        self.step('journaled subscription continues publishing', self.journal_continues)

    def positions(self, subscription, stage):
        current = json.loads(self.value(f"""
            SELECT jsonb_build_object('published',published_lsn,'replay',replay_lsn,
                   'feedback',confirmed_flush_lsn,'commits',commits,'publications',publications,
                   'sender',active_pid,'safe',restart_lsn <= confirmed_flush_lsn
                       AND confirmed_flush_lsn <= replay_lsn AND replay_lsn <= published_lsn
                       AND invalidation_reason IS NULL AND wal_status IN ('reserved','extended'))
            FROM lake_direct_{subscription}.stream JOIN pg_replication_slots USING(slot_name)
        """))
        self.evidence.setdefault('positions', {})[stage] = current
        return current

    def drained(self, subscription, stage, before, expected_commits):
        self.native_equal()
        self.wait_feedback(subscription)
        after = self.positions(subscription, stage)
        self.check(stage + ' counts each committed transaction once',
                   after['commits'] - before['commits'], expected_commits)
        self.check(stage + ' retains the same active sender', after['sender'], before['sender'])
        self.check(stage + ' converges receipt, replay and feedback',
                   after['safe'] and after['published'] == after['replay'] == after['feedback'], True)
        self.check(stage + ' advances durable WAL', self.value(
            f"""SELECT '{after["published"]}'::pg_lsn > '{before["published"]}'::pg_lsn"""), 't')
        return after

    def active_publication(self, subscription):
        before = self.positions(subscription, 'before active append')
        with closing(Session(self.sql_args())) as migrator:
            pid, = migrator.query("""
                SET statement_timeout='30s'; SET SESSION AUTHORIZATION schema_owner;
                SELECT pg_backend_pid()
            """)
            migrator.query("""
                BEGIN;
                INSERT INTO native_source VALUES (3,'source old shape');
                ALTER TABLE native_source ADD COLUMN detail text;
                INSERT INTO native_source VALUES (4,'source new shape','visible after commit');
            """)
            self.sql("INSERT INTO native_peer VALUES (2,'peer while source append open')")
            blocked = f"""
                SELECT p.pid::text FROM pg_stat_activity p
                JOIN pg_locks l USING(pid)
                WHERE p.usename='native_worker' AND {int(pid)}=ANY(pg_blocking_pids(p.pid))
                  AND l.relation='native_source'::regclass
                  AND l.mode='AccessShareLock' AND NOT l.granted
            """
            self.wait(f'SELECT EXISTS ({blocked})', 't', timeout=15)
            self.evidence['blocked_publication_backend'] = int(self.value(blocked))
            self.check('blocked publication leaves WAL positions and receipt unchanged',
                       self.positions(subscription, 'publication waits on source DDL'), before)
            self.check('other sessions still see the prior mapping', self.value(f"""
                SELECT count(*) FROM lake_replication.native_schema_status({subscription})
                WHERE status='unchanged'
            """), '2')
            migrator.query('COMMIT')
        self.drained(subscription, 'active append drained', before, 2)
        self.check('source mirror applies the old and new descriptor values', json.loads(self.value("""
            SELECT jsonb_agg(jsonb_build_array(id,note,detail) ORDER BY id)
            FROM native_mirror.native_source WHERE id IN (3,4)
        """)), [[3, 'source old shape', None], [4, 'source new shape', 'visible after commit']])

    def catalogs(self, column):
        return self.value(f"""
            SELECT count(*) FROM pg_attribute WHERE attnum>0 AND NOT attisdropped
              AND attname='{column}' AND attrelid IN ('native_source'::regclass,'native_peer'::regclass,
                 'native_mirror.native_source'::regclass,'native_mirror.native_peer'::regclass)
        """)

    def histories(self, subscription):
        return json.loads(self.value(f"""
            SELECT jsonb_object_agg(name, versions)
            FROM (
                SELECT name, jsonb_agg(columns ORDER BY jsonb_array_length(columns)) AS versions
                FROM (
                    SELECT descriptor->>'name' AS name,
                           jsonb_path_query_array(descriptor,'$.columns[*].name') AS columns
                    FROM lake_direct_{subscription}.accepted_descriptors
                ) shapes GROUP BY name
            ) tables
        """))

    def opposite_order(self, subscription):
        before = self.positions(subscription, 'before deadlock')
        histories = self.histories(subscription)
        with (closing(Session(self.sql_args() + ['-v', 'ON_ERROR_STOP=0'])) as first,
              closing(Session(self.sql_args() + ['-v', 'ON_ERROR_STOP=0'])) as second,
              ThreadPoolExecutor(max_workers=2) as executor):
            workers = (first, second)
            migrations = (('native_source', 'native_peer', 'via_source'),
                          ('native_peer', 'native_source', 'via_peer'))
            pids, xids = [], []
            for worker, (initial, _, column) in zip(workers, migrations):
                pid, = worker.query("""
                    SET deadlock_timeout='5s'; SET lock_timeout='20s'; SET statement_timeout='25s';
                    SET SESSION AUTHORIZATION schema_owner;
                    SELECT pg_backend_pid()
                """)
                pids.append(int(pid))
                xid, = worker.query(f"""
                    BEGIN; ALTER TABLE {initial} ADD COLUMN {column} text;
                    SELECT pg_current_xact_id()
                """)
                xids.append(int(xid))
            waiting = []
            for index, (worker, (_, final, column)) in enumerate(zip(workers, migrations)):
                waiting.append(executor.submit(worker.query, rf"""
                    ALTER TABLE {final} ADD COLUMN {column} text;
                    \echo :SQLSTATE
                    --
                """))
                self.wait(f"""
                    SELECT {pids[1-index]}=ANY(pg_blocking_pids({pids[index]}))
                      AND EXISTS (SELECT FROM pg_locks WHERE pid={pids[index]}
                         AND relation='{final}'::regclass AND mode='AccessExclusiveLock' AND NOT granted)
                """, 't', timeout=4)
            results = [pending.result(timeout=25) for pending in waiting]
            self.check('exactly one opposite-order migration is a deadlock victim',
                       sorted(results), [['00000'], ['40P01']])
            loser = results.index(['40P01'])
            winner = 1 - loser
            self.evidence['deadlock_error'] = ''.join(workers[loser].errors)
            workers[loser].query('ROLLBACK')
            workers[winner].query('COMMIT')
        self.check('DDL victim rolls back and survivor commits',
                   self.value(f"SELECT pg_xact_status('{xids[loser]}'), pg_xact_status('{xids[winner]}')"),
                   'aborted|committed')
        failed_column, committed_column = migrations[loser][2], migrations[winner][2]
        self.check('victim column disappears from both source and both mirror catalogs',
                   self.catalogs(failed_column), '0')
        self.check('survivor column appears in both source and both mirror catalogs',
                   self.catalogs(committed_column), '4')
        for versions in histories.values():
            versions.append([*versions[-1], committed_column])
        self.check('descriptor history contains only the committed columns',
                   self.histories(subscription), histories)
        self.check('DDL-only deadlock leaves receipt, replay and feedback unchanged',
                   self.positions(subscription, 'after DDL-only deadlock'), before)
        self.sql(f"""
            SET SESSION AUTHORIZATION schema_owner;
            BEGIN;
            ALTER TABLE native_source ADD COLUMN {failed_column} text;
            ALTER TABLE native_peer ADD COLUMN {failed_column} text;
            UPDATE native_source SET detail='updated', {failed_column}='retried' WHERE id=4;
            DELETE FROM native_source WHERE id=2;
            INSERT INTO native_peer (id,note,{committed_column},{failed_column})
                VALUES (3,'peer after retry','winner','retried');
            COMMIT;
        """)
        self.drained(subscription, 'retry drained', before, 1)
        for versions in histories.values():
            versions.append([*versions[-1], failed_column])
        self.check('retry adds only the expected final descriptors', self.histories(subscription), histories)
        self.check('exact source mirror rows after retry', json.loads(self.value(f"""
            SELECT jsonb_agg(jsonb_build_array(id,note,detail,{committed_column},{failed_column})
                             ORDER BY id) FROM native_mirror.native_source
        """)), [[1, 'source snapshot', None, None, None], [3, 'source old shape', None, None, None],
                [4, 'source new shape', 'updated', None, 'retried']])
        self.check('exact peer mirror rows after retry', json.loads(self.value(f"""
            SELECT jsonb_agg(jsonb_build_array(id,note,{committed_column},{failed_column})
                             ORDER BY id) FROM native_mirror.native_peer
        """)), [[1, 'peer snapshot', None, None], [2, 'peer while source append open', None, None],
                [3, 'peer after retry', 'winner', 'retried']])


if __name__ == '__main__':
    sys.exit(SchemaActive().run())
