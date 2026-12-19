-- Run via psql -v ON_ERROR_STOP=1 -f validation_check.sql in an empty database.
-- Heap mirrors implement the same initial-count reads without pg_lake.
BEGIN;
CREATE SCHEMA lake_direct;
CREATE TABLE lake_direct.mapping (
    source_relation regclass PRIMARY KEY,
    destination_relation regclass UNIQUE NOT NULL
);
CREATE TEMP TABLE source_a(id bigint, note text);
CREATE TEMP TABLE source_b(id bigint, note text);
CREATE TEMP TABLE mirror_a(id bigint, note text);
CREATE TEMP TABLE mirror_b(id bigint, note text);
INSERT INTO lake_direct.mapping VALUES ('source_a', 'mirror_a'), ('source_b', 'mirror_b');
\ir candidate_validation.sql

DO $$
DECLARE
    meta jsonb := jsonb_build_object('remote_relation_id', 'source_a'::regclass::oid::bigint,
                                    'relation_schema_version', 1);
    other_meta jsonb := jsonb_set(meta, '{remote_relation_id}', to_jsonb('source_b'::regclass::oid::bigint));
    insert_change jsonb := meta || '{"operation":"insert","new_tuple":{"id":"4","note":null}}';
    delete_change jsonb := meta || '{"operation":"delete","old_tuple":{"id":"4"}}';
    update_change jsonb := meta || '{"operation":"update","old_tuple":{"id":"4"},"new_tuple":{"id":"4","note":null}}';
    other_update jsonb := other_meta || '{"operation":"update","old_tuple":{"id":"4"},"new_tuple":{"id":"4","note":"other"}}';
    move_change jsonb := jsonb_set(update_change, '{new_tuple,id}', '"5"');
    truncate_change jsonb := meta || '{"operation":"truncate"}';
    input jsonb;
    planned record;
    trial record;
BEGIN
    INSERT INTO mirror_a VALUES (-9223372036854775808, 'below'), (9223372036854775807, 'above');
    SELECT * INTO STRICT planned FROM lake_direct.plan_changes(jsonb_build_array(insert_change, delete_change), true);
    IF planned.effects IS DISTINCT FROM '[]'::jsonb OR planned.expected_rows IS DISTINCT FROM 0::bigint THEN
        RAISE EXCEPTION 'canceled change produced an effect';
    END IF;

    INSERT INTO mirror_a VALUES (4, 'seed');
    INSERT INTO mirror_b VALUES (4, 'seed');
    input := jsonb_build_array(other_update, move_change);
    SELECT * INTO STRICT planned FROM lake_direct.plan_changes(input, true);
    IF planned.effects IS DISTINCT FROM input OR planned.expected_rows IS DISTINCT FROM 2::bigint THEN
        RAISE EXCEPTION 'key move did not retain ordered input';
    END IF;
    input := jsonb_build_array(other_update, truncate_change, insert_change);
    SELECT * INTO STRICT planned FROM lake_direct.plan_changes(input, true);
    IF planned.effects IS DISTINCT FROM input OR planned.expected_rows IS DISTINCT FROM 2::bigint THEN
        RAISE EXCEPTION 'truncate did not retain ordered input and DML count';
    END IF;
    SELECT * INTO STRICT planned FROM lake_direct.plan_changes(jsonb_build_array(update_change, other_update), true);
    IF NOT planned.effects @> jsonb_build_array(update_change, other_update)
       OR planned.expected_rows IS DISTINCT FROM 2::bigint THEN
        RAISE EXCEPTION 'same key in independent relations was combined';
    END IF;

    FOR trial IN SELECT * FROM (VALUES
        (jsonb_build_array(insert_change, delete_change), 'initial state mismatch%'),
        (jsonb_build_array(jsonb_set(move_change, '{old_tuple,id}', '"6"')), 'initial state mismatch%'),
        (jsonb_build_array(update_change #- '{new_tuple,note}'), 'unsupported fold change'),
        (jsonb_build_array(delete_change, insert_change), 'key reuse or invalid mutation chain'),
        (NULL::jsonb, 'invalid or oversized fold input'),
        (jsonb_build_array(truncate_change, move_change), 'ambiguous fallback window')
    ) AS cases(changes, expected) LOOP
        BEGIN
            PERFORM lake_direct.plan_changes(trial.changes, true);
            RAISE EXCEPTION 'invalid input accepted';
        EXCEPTION WHEN raise_exception THEN
            IF SQLERRM NOT LIKE trial.expected THEN RAISE; END IF;
        END;
    END LOOP;

    INSERT INTO mirror_a VALUES (4, 'duplicate');
    BEGIN
        PERFORM lake_direct.plan_changes(jsonb_build_array(move_change), true);
        RAISE EXCEPTION 'duplicate key accepted';
    EXCEPTION WHEN raise_exception THEN
        IF SQLERRM NOT LIKE 'initial state mismatch%' THEN RAISE; END IF;
    END;
END $$;
ROLLBACK;
