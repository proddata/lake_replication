#!/usr/bin/env python3
"""Exercise maintained native writer SQL using disposable PostgreSQL heaps."""
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
writer = (ROOT / 'extensions/lake_replication/native-publication.sql').read_text()
setup = '''
BEGIN;
CREATE SCHEMA writer_probe;
CREATE TABLE writer_probe.source(id bigint PRIMARY KEY,note text);
CREATE TABLE writer_probe.mirror(id bigint,note text);
CREATE TABLE writer_probe.mapping(source_relation regclass,destination_relation regclass);
INSERT INTO writer_probe.mapping VALUES ('writer_probe.source','writer_probe.mirror');
'''
checks = '''
DO $$
DECLARE
    meta jsonb := jsonb_build_object('remote_relation_id','writer_probe.source'::regclass::oid::bigint,
                                    'relation_schema_version',1);
    canceled jsonb;
    effects jsonb;
BEGIN
    canceled := jsonb_build_array(
        meta || '{"operation":"insert","new_tuple":{"id":"9","note":null}}',
        meta || '{"operation":"delete","old_tuple":{"id":"9"}}');
    effects := writer_probe.fold_candidate_changes(canceled,true);
    IF effects IS DISTINCT FROM '[]'::jsonb THEN
        RAISE EXCEPTION 'canceled key had effects';
    END IF;
    INSERT INTO writer_probe.mirror VALUES (9,NULL);
    BEGIN
        PERFORM writer_probe.fold_candidate_changes(canceled,true);
        RAISE EXCEPTION 'occupied canceled key was accepted';
    EXCEPTION WHEN raise_exception THEN
        IF SQLERRM NOT LIKE 'initial state mismatch for %' THEN RAISE; END IF;
    END;
END $$;
ROLLBACK;
'''
publication = """
CREATE TABLE writer_probe.stream(id int, system_identifier text, database_oid oid,
    timeline bigint, published_lsn pg_lsn, replay_lsn pg_lsn, last_digest text,
    commits bigint, publications bigint);
INSERT INTO writer_probe.stream SELECT 1,(pg_control_system()).system_identifier::text,
    oid,(pg_control_checkpoint()).timeline_id,'0/10','0/10',NULL,0,0
    FROM pg_database WHERE datname=current_database();
-- The heap test substitutes only the Iceberg apply boundary.
CREATE FUNCTION writer_probe.apply_payload(changes jsonb) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE c jsonb;
BEGIN
    FOR c IN SELECT * FROM jsonb_array_elements(changes) LOOP
        CASE c->>'operation'
        WHEN 'insert' THEN INSERT INTO writer_probe.mirror VALUES
            ((c#>>'{new_tuple,id}')::bigint,c#>>'{new_tuple,note}');
        WHEN 'update' THEN UPDATE writer_probe.mirror SET note=c#>>'{new_tuple,note}'
            WHERE id=(c#>>'{old_tuple,id}')::bigint;
        WHEN 'delete' THEN DELETE FROM writer_probe.mirror WHERE id=(c#>>'{old_tuple,id}')::bigint;
        END CASE;
    END LOOP;
    RETURN jsonb_array_length(changes);
END $$;
CREATE FUNCTION writer_probe.descriptor(regclass) RETURNS jsonb LANGUAGE sql AS $$ SELECT '{}'::jsonb $$;
ALTER TABLE writer_probe.mapping ADD descriptor jsonb DEFAULT '{}';
"""
retry = """
DO $$
DECLARE
    changes jsonb;
    expected jsonb;
BEGIN
    FOR trial IN 1..32 LOOP
        TRUNCATE writer_probe.mirror;
        UPDATE writer_probe.stream SET published_lsn='0/10', replay_lsn='0/10', commits=0,
            publications=0,last_digest=NULL;
        SELECT jsonb_agg(jsonb_build_object('remote_relation_id','writer_probe.source'::regclass::oid::bigint,
            'relation_schema_version',1,'operation',op,'new_tuple',jsonb_build_object('id',k::text,'note',note))
            || CASE WHEN op='update' THEN jsonb_build_object('old_tuple',jsonb_build_object('id',k::text))
                    ELSE '{}'::jsonb END ORDER BY phase,k) INTO changes
        FROM generate_series(1,trial) k CROSS JOIN (VALUES (1,'insert'),(2,'update')) x(phase,op)
        CROSS JOIN LATERAL (SELECT CASE WHEN (trial+k+phase)%5=0 THEN NULL ELSE md5((trial*k+phase)::text) END AS note) n;
        PERFORM writer_probe.publish_internal('0/10','0/19','0/20',changes,2,'ordered');
        SELECT jsonb_agg(to_jsonb(m) ORDER BY id) INTO expected FROM writer_probe.mirror m;
        IF writer_probe.publish_internal('0/10','0/19','0/20',changes,2,'grouped') THEN
            RAISE EXCEPTION 'exact cross-strategy retry was applied';
        END IF;
        BEGIN
            PERFORM writer_probe.publish_internal('0/10','0/19','0/20',changes,3,'grouped');
            RAISE EXCEPTION 'conflicting retry accepted';
        EXCEPTION WHEN raise_exception THEN
            IF SQLERRM <> 'stale or conflicting publication boundary' THEN RAISE; END IF;
        END;
        TRUNCATE writer_probe.mirror;
        UPDATE writer_probe.stream SET published_lsn='0/10', replay_lsn='0/10', commits=0,
            publications=0,last_digest=NULL;
        PERFORM writer_probe.publish_internal('0/10','0/19','0/20',changes,2,'grouped');
        IF (SELECT jsonb_agg(to_jsonb(m) ORDER BY id) FROM writer_probe.mirror m) IS DISTINCT FROM expected
           OR NOT EXISTS (SELECT FROM writer_probe.stream WHERE commits=2 AND publications=1
                         AND replay_lsn='0/20' AND published_lsn='0/20') THEN
            RAISE EXCEPTION 'grouped publication diverged in trial %', trial;
        END IF;
    END LOOP;
END $$;
ROLLBACK;
"""
fallback = """
DO $$
DECLARE
    meta jsonb := jsonb_build_object('remote_relation_id','writer_probe.source'::regclass::oid::bigint,
                                    'relation_schema_version',1);
    move jsonb;
    clear jsonb := meta || '{"operation":"truncate"}';
    planned jsonb;
    affected bigint;
BEGIN
    INSERT INTO writer_probe.mirror VALUES (100,'move');
    move := meta || '{"operation":"update","old_tuple":{"id":"100"},"new_tuple":{"id":"101","note":"moved"}}';
    SELECT effects,expected_rows INTO STRICT planned,affected
    FROM writer_probe.plan_changes(jsonb_build_array(move),true);
    IF planned IS DISTINCT FROM jsonb_build_array(move) OR affected <> 1 THEN
        RAISE EXCEPTION 'key move did not select ordered replay';
    END IF;
    SELECT effects,expected_rows INTO STRICT planned,affected
    FROM writer_probe.plan_changes(jsonb_build_array(clear),true);
    IF planned IS DISTINCT FROM jsonb_build_array(clear) OR affected <> 0 THEN
        RAISE EXCEPTION 'truncate did not select ordered replay';
    END IF;
    BEGIN
        PERFORM writer_probe.publish_internal('0/20','0/29','0/30',jsonb_build_array(move,clear),1,'grouped');
        RAISE EXCEPTION 'ambiguous window was accepted';
    EXCEPTION WHEN raise_exception THEN
        IF SQLERRM <> 'ambiguous fallback window' THEN RAISE; END IF;
    END;
    IF NOT EXISTS (SELECT FROM writer_probe.stream WHERE published_lsn='0/20'
                   AND replay_lsn='0/20' AND commits=2 AND publications=1)
       OR NOT EXISTS (SELECT FROM writer_probe.mirror WHERE id=100 AND note='move')
       OR EXISTS (SELECT FROM writer_probe.mirror WHERE id=101) THEN
        RAISE EXCEPTION 'rejected fallback changed rows or progress';
    END IF;
END $$;
ROLLBACK;
"""
subprocess.run(sys.argv[1:], input=setup + publication + writer.replace('__control__', 'writer_probe')
               + checks.removesuffix('ROLLBACK;' + chr(10))
               + 'TRUNCATE writer_probe.mirror;' + retry.removesuffix('ROLLBACK;' + chr(10)) + fallback, text=True, check=True)
