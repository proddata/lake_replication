"""Disposable ordinary publisher with a narrowly classified ordered path."""
import hashlib

PUBLISH_SHA256 = '49f2688c1bf32b1108aeb1a96e6b80e1cf9893992303ed60944a3d8b1e699dc5'

# Classify before applying anything. Never recover from a folding error by
# feeding unchecked input to apply_payload. The original request, digest,
# checkpoint and surrounding transaction remain owned by publish.sql.
ROUTE = """
    SELECT count(*), min(seq)::int INTO specials, pos
    FROM jsonb_array_elements(p_changes) WITH ORDINALITY t(c,seq)
    WHERE c->>'operation'='truncate' OR (c->>'operation'='update'
          AND c#>'{old_tuple,id}' IS DISTINCT FROM c#>'{new_tuple,id}');
    IF specials = 0 THEN
        reduced := lake_direct.fold_changes(p_changes,mode='grouped');
    ELSE
        IF specials <> 1 THEN RAISE EXCEPTION 'ambiguous fallback window'; END IF;
        special := p_changes->(pos-1);
        SELECT source_relation::oid::bigint INTO STRICT rel FROM lake_direct.mapping
            WHERE source_relation::oid=(special->>'remote_relation_id')::oid;
        meta := jsonb_build_object('remote_relation_id',rel,'relation_schema_version',1);
        -- Only the other independent mirror can have arbitrary ordinary DML.
        -- Validate all original rows there including changes that would cancel.
        SELECT coalesce(jsonb_agg(c ORDER BY seq),'[]'::jsonb) INTO guards
        FROM jsonb_array_elements(p_changes) WITH ORDINALITY t(c,seq)
        WHERE c->'remote_relation_id' IS DISTINCT FROM to_jsonb(rel);
        IF special->>'operation'='truncate' THEN
            IF special IS DISTINCT FROM (meta || '{"operation":"truncate"}'::jsonb) THEN
                RAISE EXCEPTION 'invalid truncate';
            END IF;
            -- The only same-table suffix allowed is one complete insert into
            -- the now empty table. A preexisting key is valid after TRUNCATE.
            SELECT jsonb_agg(c ORDER BY seq) INTO same_table
            FROM jsonb_array_elements(p_changes) WITH ORDINALITY t(c,seq)
            WHERE c->'remote_relation_id'=to_jsonb(rel);
            IF same_table->0 IS DISTINCT FROM special OR jsonb_array_length(same_table)>2 THEN
                RAISE EXCEPTION 'ambiguous fallback window';
            END IF;
            IF jsonb_array_length(same_table)=2 THEN
                suffix := same_table->1;
                new_id := suffix#>>'{new_tuple,id}';
                IF new_id IS NULL OR new_id<>new_id::bigint::text
                   OR coalesce(jsonb_typeof(suffix#>'{new_tuple,note}'),'') NOT IN ('string','null')
                   OR suffix IS DISTINCT FROM (meta || jsonb_build_object('operation','insert',
                      'new_tuple',jsonb_build_object('id',new_id,'note',suffix#>'{new_tuple,note}'))) THEN
                    RAISE EXCEPTION 'invalid truncate suffix';
                END IF;
            END IF;
            -- PostgreSQL TRUNCATE contributes zero to ROW_COUNT.
            non_dml := 1;
        ELSE
            IF jsonb_array_length(guards)+1 <> jsonb_array_length(p_changes) THEN
                RAISE EXCEPTION 'ambiguous fallback window';
            END IF;
            -- A key move requires exactly one old key and zero new keys.
            -- Retain the original update's other fields for strict validation.
            -- Use the two synthetic changes for guards only, never for replay.
            IF special->'remote_relation_id' IS DISTINCT FROM to_jsonb(rel) OR
               jsonb_typeof(special#>'{old_tuple,id}') IS DISTINCT FROM 'string' OR
               jsonb_typeof(special#>'{new_tuple,id}') IS DISTINCT FROM 'string' THEN
                RAISE EXCEPTION 'invalid key move';
            END IF;
            guards := guards || jsonb_build_array(
                jsonb_set(special,'{new_tuple,id}',special#>'{old_tuple,id}'),
                meta || jsonb_build_object('operation','insert','new_tuple',special->'new_tuple'));
        END IF;
        PERFORM lake_direct.fold_changes(guards,false);
        reduced := p_changes;
    END IF;
"""


def fallback_sql(source):
    if hashlib.sha256(source).hexdigest() != PUBLISH_SHA256:
        raise ValueError('review changed grouped publisher before installing fallback')
    return (source.decode()
            .replace('    reduced jsonb;', '''    reduced jsonb;
    specials int;
    pos int;
    special jsonb;
    rel bigint;
    meta jsonb;
    guards jsonb;
    same_table jsonb;
    suffix jsonb;
    new_id text;
    non_dml int := 0;''')
            .replace("    reduced := lake_direct.fold_changes(p_changes,mode='grouped');", ROUTE)
            .replace('jsonb_array_length(reduced)::bigint THEN',
                     'jsonb_array_length(reduced)::bigint - non_dml THEN'))
