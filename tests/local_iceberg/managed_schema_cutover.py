#!/usr/bin/env python3
"""Rehearse an owner-controlled nullable append on a disposable installed Iceberg mirror."""
from contextlib import closing
import sys

from managed_native import ManagedNative
from session import Session


class SchemaCutover(ManagedNative):
    check_monitor = True

    def drop_and_verify(self, subscription):
        self.evidence['scope'] = __doc__
        self.evidence['unqualified'].extend(['automatic DDL', 'multiple writers', 'other type changes'])
        control = f'lake_direct_{subscription}'
        shape = f'SELECT status FROM lake_replication.native_schema_status({subscription})'
        positions = f"""SELECT published_lsn,replay_lsn,confirmed_flush_lsn,commits
            FROM {control}.stream JOIN pg_replication_slots USING(slot_name)"""
        attributes = """SELECT count(*) FROM pg_attribute WHERE attname='detail' AND NOT attisdropped
            AND attrelid IN ('native_source'::regclass,'native_mirror.native_source'::regclass)"""
        with closing(Session(self.sql_args())) as owner:
            owner.query("""SET statement_timeout='10s'; SET lock_timeout='2s';
                SELECT pg_advisory_lock(0x4C534243,
                    ('native_source'::regclass::oid::bigint-2147483648)::integer)""")
            self.wait_feedback(subscription)
            self.stop_native()
            before = self.value(positions)
            boundary = before.split('|')[0]
            append = f"SELECT lake_replication.append_native_nullable_text({subscription},"
            target = self.value("SELECT 'native_mirror.native_source'::regclass::oid")
            self.check('admin cannot execute private append', self.value("""
                SELECT has_function_privilege('lake_replication_admin',
                    'lake_replication.append_native_nullable_text(bigint,pg_lsn,regclass,text)', 'EXECUTE')
                """), 'f')
            for outcome in ('ROLLBACK', 'COMMIT'):
                result = owner.query(f"BEGIN; {append}'{boundary}','native_source','detail')")
                self.check('append returns original mirror before ' + outcome, result, [target])
                self.check('mapping matches both schemas before ' + outcome, owner.query(shape), ['unchanged'])
                self.check('other session sees neither addition before ' + outcome, self.value(attributes), '0')
                owner.query(outcome)
                self.check('catalog visibility after ' + outcome, self.value(attributes),
                           '0' if outcome == 'ROLLBACK' else '2')
                self.check('mapping matches both schemas after ' + outcome, self.value(shape), 'unchanged')
                self.check('schema changes preserve publication and feedback after ' + outcome,
                           self.value(positions), before)
                self.native_equal()
            self.check('existing Iceberg rows have NULL in new column', self.value(
                'SELECT count(detail)=0 AND count(*)>0 FROM native_mirror.native_source'), 't')
            owner.query('ALTER SUBSCRIPTION managed_native ENABLE')
        self.wait("SELECT slot_active AND service_state='running' FROM lake_replication.native_subscription_status "
                  "WHERE subscription_name='managed_native'", 't')
        self.change_and_wait("""BEGIN;
            UPDATE native_source SET detail='updated' WHERE id=1;
            INSERT INTO native_source VALUES (900,'new','inserted');
            COMMIT""")
        self.wait_feedback(subscription)
        self.check('both new values published after cutover', self.value(
            "SELECT string_agg(detail,',' ORDER BY id) FROM native_mirror.native_source"), 'updated,inserted')
        self.verify_monitor('ok', 0)
        self.stop_native()
        stopped_positions = self.value(positions)
        new_boundary = stopped_positions.split('|')[0]

        def denied_append(label, reason, *, source='native_source', column="'blocked'"):
            denial = self.sql(f"""SET statement_timeout='10s';
                SELECT pg_advisory_lock(0x4C534243,
                    ('native_source'::regclass::oid::bigint-2147483648)::integer);
                BEGIN; {append}'{new_boundary}','{source}',{column})""", required=False)
            self.check(label, denial.returncode != 0 and reason in denial.stderr, True)

        denied_append('unregistered source prevents append', 'requires a registered source table',
                      source='native_mirror.native_source')
        denied_append('oversized identifier prevents append', 'invalid native append column name',
                      column="repeat('x', current_setting('max_identifier_length')::integer+1)")
        denied_append('existing column prevents append', 'already exists', column="'detail'")
        with closing(Session(self.sql_args())) as reader:
            reader.query('BEGIN; SELECT id FROM native_source LIMIT 1')
            denied_append('source reader prevents the DDL lock upgrade', 'could not obtain lock on relation')
        # A matching receipt alone is insufficient when a stopped slot has queued writes.
        self.sql("INSERT INTO native_source VALUES (901,'pending',NULL)")
        denied_append('pending transaction prevents a second boundary proof', 'pending output')
        self.check('refused appends preserve the frozen mapping', self.value(shape), 'unchanged')
        self.check('refused appends preserve publication and feedback', self.value(positions), stopped_positions)
        self.change_and_wait('ALTER SUBSCRIPTION managed_native ENABLE')
        self.wait_feedback(subscription)
        super().drop_and_verify(subscription)


if __name__ == '__main__':
    sys.exit(SchemaCutover().run())
