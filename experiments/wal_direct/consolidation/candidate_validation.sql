-- Disposable two-mirror experiment only. The caller owns the stream row,
-- mapping and schema locks, exclusive writer discipline and original receipt.
-- Never publish the result in pieces or feed streamed chunks through here.
CREATE FUNCTION lake_direct.fold_candidate_changes(p_changes jsonb, p_group boolean)
RETURNS jsonb LANGUAGE plpgsql SET search_path = pg_catalog, lake_direct AS $$
DECLARE
    target record;
    invalid_chain boolean;
    required_counts jsonb;
    mismatch boolean;
    lower_key bigint;
    upper_key bigint;
    folded jsonb;
BEGIN
    IF p_group IS NULL OR jsonb_typeof(p_changes) IS DISTINCT FROM 'array'
       OR jsonb_array_length(p_changes) > 4096 OR octet_length(p_changes::text) > 8388608 THEN
        RAISE EXCEPTION 'invalid or oversized fold input';
    END IF;

    -- staging.rs synthesizes old_tuple from the new key when pgoutput omits
    -- an unchanged update identity. Reconstruct the exact allowed object to
    -- reject partial TOAST, changed keys, extra fields and noncanonical IDs.
    IF EXISTS (
        WITH decoded AS (
            SELECT c, c->>'operation' AS op, c#>'{new_tuple,note}' AS note,
                   CASE WHEN c->>'operation' = 'insert' THEN c#>>'{new_tuple,id}'
                        ELSE c#>>'{old_tuple,id}' END AS k
            FROM jsonb_array_elements(p_changes) AS input(c)
        )
        SELECT FROM decoded d
        LEFT JOIN lake_direct.mapping m ON m.source_relation::oid = (c->>'remote_relation_id')::oid
        WHERE m.source_relation IS NULL OR op IS NULL OR op NOT IN ('insert','update','delete')
           OR k IS NULL OR k <> k::bigint::text
           OR (op <> 'delete' AND (note IS NULL OR jsonb_typeof(note) NOT IN ('string','null')))
           OR c IS DISTINCT FROM (
               jsonb_build_object('remote_relation_id', m.source_relation::oid::bigint,
                                  'relation_schema_version', 1, 'operation', op)
               || CASE WHEN op = 'insert' THEN '{}'::jsonb
                       ELSE jsonb_build_object('old_tuple', jsonb_build_object('id', k)) END
               || CASE WHEN op = 'delete' THEN '{}'::jsonb
                       ELSE jsonb_build_object('new_tuple', jsonb_build_object('id', k, 'note', note)) END
           )
    ) THEN
        RAISE EXCEPTION 'unsupported fold change';
    END IF;

    -- Legal chains are an optional initial insert, zero or more updates
    -- and an optional terminal delete. Keep canceled keys in the guards.
    WITH changes AS (
        SELECT c, seq, (c->>'remote_relation_id')::bigint AS rel,
               coalesce(c#>>'{old_tuple,id}', c#>>'{new_tuple,id}')::bigint AS id,
               c->>'operation' AS op
        FROM jsonb_array_elements(p_changes) WITH ORDINALITY AS input(c, seq)
    ), chains AS (
        SELECT *, min(seq) OVER keys AS first_seq, max(seq) OVER keys AS last_seq,
               first_value(op) OVER (PARTITION BY rel, id ORDER BY seq) AS first_op
        FROM changes WINDOW keys AS (PARTITION BY rel, id)
    ), effects AS (
        SELECT *, CASE WHEN first_op <> 'insert' THEN c
                       WHEN op <> 'delete' THEN (c - 'old_tuple') || '{"operation":"insert"}'::jsonb
                  END AS effect
        FROM chains
    )
    SELECT bool_or((op = 'insert' AND seq <> first_seq) OR (op = 'delete' AND seq <> last_seq)),
           jsonb_agg(jsonb_build_object('rel', rel, 'id', id, 'expected', (first_op <> 'insert')::int))
               FILTER (WHERE seq = first_seq),
           coalesce(jsonb_agg(effect ORDER BY CASE WHEN p_group THEN rel END,
                                              CASE WHEN p_group THEN effect->>'operation' END, seq)
                    FILTER (WHERE seq = last_seq AND effect IS NOT NULL), '[]'::jsonb)
    INTO invalid_chain, required_counts, folded FROM effects;
    IF invalid_chain THEN
        RAISE EXCEPTION 'key reuse or invalid mutation chain';
    END IF;

    FOR target IN SELECT source_relation::oid::bigint AS rel, destination_relation
                  FROM lake_direct.mapping ORDER BY source_relation::oid LOOP
        SELECT min(g.id), max(g.id) INTO lower_key, upper_key
        FROM jsonb_to_recordset(required_counts) AS g(rel bigint, id bigint)
        WHERE g.rel = target.rel;
        CONTINUE WHEN lower_key IS NULL;
        EXECUTE format($guard$
            SELECT EXISTS (
                SELECT FROM jsonb_to_recordset($1) AS g(rel bigint, id bigint, expected int)
                LEFT JOIN (
                    SELECT id FROM %s WHERE id BETWEEN %L::bigint AND %L::bigint
                ) AS mirror ON mirror.id = g.id
                WHERE g.rel = $2 GROUP BY g.id, g.expected HAVING count(mirror.id) <> g.expected
            )
        $guard$, target.destination_relation, lower_key, upper_key) INTO mismatch USING required_counts, target.rel;
        IF mismatch THEN
            RAISE EXCEPTION 'initial state mismatch for %', target.destination_relation;
        END IF;
    END LOOP;
    RETURN folded;
END $$;
REVOKE ALL ON FUNCTION lake_direct.fold_candidate_changes(jsonb, boolean) FROM PUBLIC;

-- The caller validates frozen relation shapes and bounds the original request.
-- Classify a narrow ordered fallback before applying changes. The original
-- effects can be replayed once their layout and initial state are validated.
CREATE FUNCTION lake_direct.plan_changes(p_changes jsonb, p_group boolean)
RETURNS TABLE (effects jsonb, expected_rows bigint)
LANGUAGE plpgsql SET search_path = pg_catalog, lake_direct AS $$
DECLARE
    specials int;
    pos int;
    special jsonb;
    rel bigint;
    meta jsonb;
    guards jsonb;
    same_table jsonb;
    suffix jsonb;
    new_id text;
    non_dml int := 0;
BEGIN
    IF p_group IS NULL OR jsonb_typeof(p_changes) IS DISTINCT FROM 'array'
       OR jsonb_array_length(p_changes) > 4096 OR octet_length(p_changes::text) > 8388608 THEN
        RAISE EXCEPTION 'invalid or oversized fold input';
    END IF;

    SELECT count(*), min(seq)::int INTO specials, pos
    FROM jsonb_array_elements(p_changes) WITH ORDINALITY t(c,seq)
    WHERE c->>'operation'='truncate' OR (c->>'operation'='update'
          AND c#>'{old_tuple,id}' IS DISTINCT FROM c#>'{new_tuple,id}');
    IF specials = 0 THEN
        effects := lake_direct.fold_candidate_changes(p_changes, p_group);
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
        PERFORM lake_direct.fold_candidate_changes(guards, false);
        effects := p_changes;
    END IF;
    expected_rows := jsonb_array_length(effects)::bigint - non_dml;
    RETURN NEXT;
END $$;
REVOKE ALL ON FUNCTION lake_direct.plan_changes(jsonb, boolean) FROM PUBLIC;
