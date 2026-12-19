CREATE FUNCTION __control__.fold_candidate_changes(p_changes jsonb, p_group boolean)
RETURNS jsonb LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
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
        LEFT JOIN __control__.mapping m ON m.source_relation::oid = (c->>'remote_relation_id')::oid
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
                  FROM __control__.mapping ORDER BY source_relation::oid LOOP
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
REVOKE ALL ON FUNCTION __control__.fold_candidate_changes(jsonb, boolean) FROM PUBLIC;

CREATE FUNCTION __control__.publish_internal(
    p_previous pg_lsn, p_commit pg_lsn, p_end pg_lsn, p_changes jsonb, p_transactions bigint, p_strategy text
) RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    state __control__.stream%ROWTYPE;
    receipt text;
    effects jsonb;
BEGIN
    IF p_previous IS NULL OR p_commit IS NULL OR p_end IS NULL
       OR p_previous>p_commit OR p_commit>=p_end
       OR p_transactions IS NULL OR p_transactions NOT BETWEEN 1 AND 32
       OR jsonb_typeof(p_changes) IS DISTINCT FROM 'array' THEN
        RAISE EXCEPTION 'invalid direct batch';
    END IF;
    IF jsonb_array_length(p_changes)>4096 OR octet_length(p_changes::text)>8388608 THEN
        RAISE EXCEPTION 'oversized direct batch';
    END IF;
    SELECT * INTO STRICT state FROM __control__.stream WHERE id=1 FOR UPDATE;
    IF state.system_identifier<>(pg_control_system()).system_identifier::text
       OR state.database_oid<>(SELECT oid FROM pg_database WHERE datname=current_database())
       OR state.timeline<>(pg_control_checkpoint()).timeline_id THEN
        RAISE EXCEPTION 'source identity or timeline changed';
    END IF;
    receipt := 'native-v1:' || encode(sha256(convert_to(jsonb_build_array(
        p_previous,p_commit,p_end,p_transactions,p_changes)::text,'UTF8')), 'hex');
    IF p_end=state.published_lsn AND state.last_digest=receipt THEN RETURN false; END IF;
    IF p_previous<>state.published_lsn OR p_end<=state.published_lsn THEN
        RAISE EXCEPTION 'stale or conflicting publication boundary';
    END IF;
    IF p_strategy = 'grouped' THEN
        PERFORM __control__.apply_payload('[]'::jsonb);
        IF NOT EXISTS (SELECT FROM __control__.mapping) OR EXISTS (
            SELECT FROM __control__.mapping m
            JOIN pg_class s ON s.oid=m.source_relation
            WHERE s.relkind<>'r' OR s.relreplident<>'d' OR s.relispartition OR s.relhassubclass
               OR m.descriptor IS DISTINCT FROM __control__.descriptor(m.source_relation)
               OR NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid=s.oid AND contype='p'
                              AND conkey=ARRAY[1]::smallint[] AND NOT condeferrable)
               OR EXISTS (SELECT FROM unnest(ARRAY[m.source_relation,m.destination_relation]) r
                          WHERE (SELECT array_agg(attname::text || '/' || atttypid::text ORDER BY attnum)
                                 FROM pg_attribute WHERE attrelid=r AND attnum>0)
                                IS DISTINCT FROM ARRAY['id/20','note/25'])
        ) THEN
            RAISE EXCEPTION 'unsupported grouped relation descriptor';
        END IF;
        effects := __control__.fold_candidate_changes(p_changes,true);
        IF __control__.apply_payload(effects) IS DISTINCT FROM jsonb_array_length(effects)::bigint THEN
            RAISE EXCEPTION 'unexpected grouped row count';
        END IF;
    ELSIF p_strategy = 'ordered' THEN
        PERFORM __control__.apply_payload(p_changes);
    ELSE
        RAISE EXCEPTION 'invalid native publication strategy';
    END IF;
    UPDATE __control__.stream
    SET published_lsn=p_end, last_digest=receipt, commits=commits+p_transactions,
        publications=publications+1, replay_lsn=p_end
    WHERE id=1;
    RETURN true;
END $$;
