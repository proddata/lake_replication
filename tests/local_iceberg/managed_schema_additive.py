#!/usr/bin/env python3
"""Opt-in native nullable appends with queued WAL and live CDC."""
import sys

from managed_native import ManagedNative


class AdditiveChecks:
    native_options = "lake_schema_evolution='additive',"

    def drop_and_verify(self, subscription):
        self.evidence['scope'] = __doc__
        control = f'lake_direct_{subscription}'
        status = f'SELECT status FROM lake_replication.native_schema_status({subscription})'
        history = f'SELECT count(*) FROM {control}.descriptor_history'
        positions = f"""SELECT published_lsn,replay_lsn,confirmed_flush_lsn,commits
            FROM {control}.stream JOIN pg_replication_slots USING(slot_name)"""
        self.check('administrator sees additive policy', self.value(f'''
            SELECT schema_evolution FROM lake_replication.native_subscription_status
            WHERE subscription_id={subscription}'''), 'additive')
        self.stop_native()
        before = self.value(positions)
        self.sql('CREATE ROLE app_owner; ALTER TABLE native_source OWNER TO app_owner')
        self.check('source owner has no mirror schema access', self.value(
            "SELECT has_schema_privilege('app_owner','native_mirror','USAGE')"), 'f')
        self.sql('BEGIN; ALTER TABLE native_source ADD COLUMN detail text; ROLLBACK')
        self.check('rollback preserves both catalogs', self.value(status), 'unchanged')
        self.check('rollback discards descriptor', self.value(history), '0')
        for alteration in ('ADD COLUMN invalid text DEFAULT 1', 'ADD COLUMN invalid int NOT NULL DEFAULT 1',
                           'ALTER COLUMN note TYPE text USING upper(note)',
                           'ADD COLUMN invalid numeric', 'ADD COLUMN invalid numeric(39,2)',
                           'ADD COLUMN invalid numeric(4,5)', 'ADD COLUMN invalid numeric(4,-1)',
                           'ADD COLUMN invalid text[]', 'ADD COLUMN invalid text COLLATE "C"',
                           'ADD COLUMN invalid json', 'RENAME COLUMN note TO renamed', 'DROP COLUMN note'):
            result = self.sql('ALTER TABLE native_source ' + alteration, required=False)
            self.check('refuse ' + alteration, result.returncode != 0 and 'native additive' in result.stderr, True)
        self.check('failed DDL preserves mapping', self.value(status), 'unchanged')
        self.sql("""
            SET SESSION AUTHORIZATION app_owner;
            BEGIN;
            INSERT INTO native_source VALUES (41,'old');
            UPDATE native_source SET note='queued' WHERE id=1;
            ALTER TABLE native_source ADD COLUMN detail text;
            INSERT INTO native_source VALUES (42,'intermediate','new');
            COMMIT;
            ALTER TABLE native_source ADD COLUMN "Group" integer;
            UPDATE native_source SET "Group"=7 WHERE id=42;
        """)
        self.check('two approved descriptors', self.value(history), '2')
        self.check('DDL never advances feedback or receipts', self.value(positions), before)
        self.check('existing mirror rows have nulls', self.value(
            'SELECT count(detail)=0 AND count("Group")=0 AND count(*)>0 FROM native_mirror.native_source'), 't')
        self.change_and_wait('ALTER SUBSCRIPTION managed_native ENABLE')
        self.wait_feedback(subscription)
        self.change_and_wait("""
            ALTER TABLE native_source ADD COLUMN enabled boolean, ADD COLUMN counter bigint;
            UPDATE native_source SET detail='live',enabled=true,counter=12345678901 WHERE id=41;
            DELETE FROM native_source WHERE id=42;
            INSERT INTO native_source VALUES (43,'live','new',8,false,0);
        """)
        self.wait_feedback(subscription)
        self.typed_additions()
        self.wait_feedback(subscription)
        self.check('live mirror and source match frozen mapping', self.value(status), 'unchanged')
        if self.check_monitor:
            self.verify_monitor('ok', 0)
        super().drop_and_verify(subscription)

    def typed_additions(self):
        self.change_and_wait("""
            SET SESSION AUTHORIZATION app_owner;
            ALTER TABLE native_source
                ADD COLUMN code varchar(12), ADD COLUMN amount numeric(38,6),
                ADD COLUMN token uuid, ADD COLUMN day date,
                ADD COLUMN local_time timestamp(3), ADD COLUMN instant timestamptz(6),
                ADD COLUMN small smallint, ADD COLUMN ratio real, ADD COLUMN score double precision,
                ADD COLUMN fixed char(4), ADD COLUMN payload bytea, ADD COLUMN attributes jsonb;
            INSERT INTO native_source
                (id,note,code,amount,token,day,local_time,instant,small,ratio,score,fixed,payload,attributes)
            VALUES (44,'typed','café',12345678901234567890123456789012.123456,
                    'd6a43a9d-dbd1-4b2e-8560-d94aa5e7bb15','2024-02-29',
                    '2024-02-29 10:11:12.123','2024-02-29 10:11:12.123456+03',
                    -32768,1.25,2.75,'ab',decode('00ff','hex'),'{"a":[null,true]}');
        """)
        self.check('all column type modifiers survive mirror DDL', self.value("""
            SELECT NOT EXISTS (
                SELECT attname,atttypid,atttypmod FROM pg_attribute
                WHERE attrelid='native_source'::regclass AND attnum>0 AND NOT attisdropped
                EXCEPT SELECT attname,atttypid,atttypmod FROM pg_attribute
                WHERE attrelid='native_mirror.native_source'::regclass AND attnum>0 AND NOT attisdropped
            )"""), 't')
        self.change_and_wait("""
            UPDATE native_source SET amount=-0.100001, attributes='null', payload=NULL WHERE id=44;
            UPDATE native_source SET amount=0,code='old row',day='2000-01-01' WHERE id=1;
        """)


class Additive(AdditiveChecks, ManagedNative):
    check_monitor = True


if __name__ == '__main__':
    sys.exit(Additive().run())
