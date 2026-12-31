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

-- The caller validates frozen relation shapes and bounds the original request.
-- Classify a narrow ordered fallback before applying changes. The original
-- effects can be replayed once their layout and initial state are validated.
CREATE FUNCTION __control__.plan_changes(p_changes jsonb, p_group boolean)
RETURNS TABLE (effects jsonb, expected_rows bigint)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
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
        effects := __control__.fold_candidate_changes(p_changes, p_group);
    ELSE
        IF specials <> 1 THEN RAISE EXCEPTION 'ambiguous fallback window'; END IF;
        special := p_changes->(pos-1);
        SELECT source_relation::oid::bigint INTO STRICT rel FROM __control__.mapping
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
        PERFORM __control__.fold_candidate_changes(guards, false);
        effects := p_changes;
    END IF;
    expected_rows := jsonb_array_length(effects)::bigint - non_dml;
    RETURN NEXT;
END $$;
REVOKE ALL ON FUNCTION __control__.plan_changes(jsonb, boolean) FROM PUBLIC;

CREATE FUNCTION __control__.publish_internal(
    p_previous pg_lsn, p_commit pg_lsn, p_end pg_lsn, p_changes jsonb, p_transactions bigint, p_strategy text
) RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    state __control__.stream%ROWTYPE;
    receipt text;
    effects jsonb;
    expected_rows bigint;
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
    IF coalesce(state.replay_lsn,state.published_lsn) <> state.published_lsn
       OR EXISTS (SELECT FROM __control__.stream_transaction WHERE transaction_id=pg_current_xact_id_if_assigned()) THEN
        RAISE EXCEPTION 'ordinary publication requires completed stream recovery' USING ERRCODE='55000';
    END IF;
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
        SELECT plan.effects,plan.expected_rows INTO STRICT effects,expected_rows
        FROM __control__.plan_changes(p_changes,true) AS plan;
        IF __control__.apply_payload(effects) IS DISTINCT FROM expected_rows THEN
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

-- Streamed changes and their receipt must commit in the same transaction.
CREATE TABLE __control__.stream_transaction (
    transaction_id xid8 PRIMARY KEY,
    previous_lsn pg_lsn NOT NULL,
    change_count bigint NOT NULL DEFAULT 0,
    chunk_count bigint NOT NULL DEFAULT 0
);
REVOKE ALL ON TABLE __control__.stream_transaction FROM PUBLIC;

CREATE FUNCTION __control__.require_stream_receipt()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF EXISTS (SELECT FROM __control__.stream_transaction WHERE transaction_id=NEW.transaction_id) THEN
        RAISE EXCEPTION 'native streamed publication has no receipt' USING ERRCODE='55000';
    END IF;
    RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER require_stream_receipt
AFTER INSERT ON __control__.stream_transaction DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW EXECUTE FUNCTION __control__.require_stream_receipt();

CREATE FUNCTION __control__.lock_ordered_stream()
RETURNS __control__.stream LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    registration record;
    state __control__.stream%ROWTYPE;
BEGIN
    PERFORM lake_replication.assert_native_worker(__subscription__,
        current_setting('lake_replication.native_generation',true)::bigint);
    SELECT * INTO STRICT registration FROM lake_replication.native_registration
    WHERE subscription_id=__subscription__;
    IF registration.publication_strategy <> 'ordered' THEN
        RAISE EXCEPTION 'native streamed publication requires ordered strategy' USING ERRCODE='55000';
    END IF;

    SELECT * INTO STRICT state FROM __control__.stream WHERE id=1 FOR UPDATE;
    IF state.slot_name <> registration.slot_name OR state.publication <> registration.publication
       OR state.system_identifier <> registration.system_identifier::text
       OR state.database_oid <> registration.database_oid OR state.timeline <> registration.timeline
       OR state.replay_lsn IS NULL OR state.replay_lsn > state.published_lsn THEN
        RAISE EXCEPTION 'native streamed publication has invalid stream state' USING ERRCODE='55000';
    END IF;
    RETURN state;
END $$;

-- These entry points are granted explicitly for the private streamed fixture.
CREATE FUNCTION __control__.stream_begin(p_previous pg_lsn)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    state __control__.stream%ROWTYPE;
BEGIN
    state := __control__.lock_ordered_stream();
    IF p_previous IS DISTINCT FROM state.published_lsn THEN
        RAISE EXCEPTION 'stale streamed publication boundary' USING ERRCODE='55000';
    END IF;
    INSERT INTO __control__.stream_transaction(transaction_id,previous_lsn)
    VALUES (pg_current_xact_id(),p_previous);
    RETURN true;
END $$;

CREATE FUNCTION __control__.stream_apply(p_payload jsonb)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    state __control__.stream%ROWTYPE;
BEGIN
    state := __control__.lock_ordered_stream();
    UPDATE __control__.stream_transaction
    SET change_count=change_count+jsonb_array_length(p_payload), chunk_count=chunk_count+1
    WHERE transaction_id=pg_current_xact_id() AND previous_lsn=state.published_lsn;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native streamed publication has not begun' USING ERRCODE='55000';
    END IF;
    PERFORM __control__.apply_payload(p_payload);
    RETURN true;
END $$;

CREATE FUNCTION __control__.stream_finish(
    p_previous pg_lsn, p_commit pg_lsn, p_end pg_lsn,
    p_rows bigint, p_bytes bigint, p_chunks bigint, p_digest text
) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    state __control__.stream%ROWTYPE;
BEGIN
    state := __control__.lock_ordered_stream();
    IF p_previous IS DISTINCT FROM state.published_lsn OR p_commit IS NULL OR p_end IS NULL
       OR p_commit<p_previous OR p_end<=p_commit
       OR p_rows IS NULL OR p_rows<=0 OR p_bytes IS NULL OR p_bytes<=0
       OR p_chunks IS NULL OR p_chunks<=0 OR p_digest IS NULL OR p_digest !~ '^[0-9a-f]{64}$' THEN
        RAISE EXCEPTION 'invalid streamed publication receipt' USING ERRCODE='55000';
    END IF;

    DELETE FROM __control__.stream_transaction
    WHERE transaction_id=pg_current_xact_id() AND previous_lsn=p_previous
        AND change_count=p_rows AND chunk_count=p_chunks;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'streamed publication receipt does not match applied changes' USING ERRCODE='55000';
    END IF;
    UPDATE __control__.stream
    SET published_lsn=p_end, last_digest='sha256:'||p_digest, commits=commits+1,
        publications=publications+1, last_large_rows=p_rows, last_large_bytes=p_bytes, last_large_chunks=p_chunks
    WHERE id=1;
    RETURN true;
END $$;

CREATE FUNCTION __control__.stream_advance(p_published pg_lsn)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    state __control__.stream%ROWTYPE;
BEGIN
    state := __control__.lock_ordered_stream();
    IF p_published IS DISTINCT FROM state.published_lsn
       OR EXISTS (SELECT FROM __control__.stream_transaction WHERE transaction_id=pg_current_xact_id_if_assigned()) THEN
        RAISE EXCEPTION 'invalid streamed replay floor advance' USING ERRCODE='55000';
    END IF;
    IF state.replay_lsn < p_published THEN
        UPDATE __control__.stream SET replay_lsn=p_published WHERE id=1;
    END IF;
    RETURN true;
END $$;

-- The supervisor calls this after reaping the capture process. The launcher
-- replaces the supervisor, and the launch trigger retires the old spill owner.
CREATE FUNCTION __control__.stream_retire(p_generation bigint)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    registration record;
    slot_active boolean;
BEGIN
    PERFORM FROM lake_replication.service_status
    WHERE subscription_id=__subscription__ AND desired_state='running'
    FOR NO KEY UPDATE NOWAIT;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native worker is stopped or obsolete' USING ERRCODE='42501';
    END IF;
    -- Take the update lock before owner admission takes its shared launch lock.
    PERFORM FROM lake_replication.worker_launch_config
    WHERE subscription_id=__subscription__ AND config_generation=p_generation
      AND desired_state='running' AND publication_mode='native' AND native_failure IS NULL
    FOR NO KEY UPDATE NOWAIT;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native worker is stopped or obsolete' USING ERRCODE='42501';
    END IF;
    PERFORM FROM lake_replication.native_spill_owner(__subscription__,p_generation);

    SELECT * INTO STRICT registration FROM lake_replication.native_registration
    WHERE subscription_id=__subscription__;
    IF registration.publication_strategy <> 'ordered' THEN
        RAISE EXCEPTION 'native stream retirement requires ordered strategy' USING ERRCODE='55000';
    END IF;
    SELECT slot.active INTO slot_active FROM pg_replication_slots slot
    WHERE slot.slot_name=registration.slot_name AND slot.datoid=registration.database_oid
      AND slot.slot_type='logical' AND slot.plugin='pgoutput' AND NOT slot.temporary;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native stream retirement requires the registered logical slot' USING ERRCODE='55000';
    END IF;
    IF slot_active IS DISTINCT FROM false THEN
        RAISE EXCEPTION 'native stream retirement requires an inactive slot' USING ERRCODE='55P03';
    END IF;

    UPDATE lake_replication.worker_launch_config
    SET config_generation=config_generation+1
    WHERE subscription_id=__subscription__ AND config_generation=p_generation;
    RETURN true;
END $$;
REVOKE ALL ON FUNCTION __control__.stream_retire(bigint) FROM PUBLIC;

-- A live owner may reconcile an older generation of the same stream. Keep
-- the live and obsolete owners locked through the filesystem operation.
CREATE FUNCTION __control__.stream_predecessor(p_generation bigint, p_old bigint)
RETURNS TABLE(system_identifier text,database_oid text,subscription_id bigint,stream_id uuid,generation bigint)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    owner record;
BEGIN
    SELECT * INTO STRICT owner FROM lake_replication.native_spill_owner(__subscription__,p_generation);
    RETURN QUERY
        SELECT g.system_identifier::text,g.database_oid::text,g.subscription_id,g.stream_id,g.generation
        FROM lake_replication.native_spill_generations g
        JOIN lake_replication.native_registration n ON n.subscription_id=g.subscription_id
        WHERE g.subscription_id=owner.subscription_id AND g.generation=p_old
          AND g.generation<owner.generation AND g.obsolete
          AND g.system_identifier=n.system_identifier AND g.database_oid=n.database_oid
          AND g.timeline=n.timeline AND g.stream_id=owner.stream_id
          AND n.publication_strategy='ordered'
        FOR SHARE OF g NOWAIT;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native spill predecessor is not an obsolete generation of this ordered stream'
            USING ERRCODE='42501';
    END IF;
END $$;
REVOKE ALL ON FUNCTION __control__.stream_predecessor(bigint,bigint) FROM PUBLIC;

-- Only the DDL guard writes history. A prefix match alone cannot authorize a
-- descriptor that never belonged to this mirror.
CREATE TABLE __control__.descriptor_history (
    source_relation regclass NOT NULL,
    descriptor jsonb NOT NULL
);
REVOKE ALL ON __control__.descriptor_history FROM PUBLIC;
CREATE VIEW __control__.accepted_descriptors AS
    SELECT source_relation,descriptor,
           (SELECT schema_evolution='additive' FROM lake_replication.native_registration
            WHERE subscription_id=__subscription__) AS append_base
    FROM __control__.mapping
    UNION ALL
    SELECT source_relation,descriptor,false FROM __control__.descriptor_history;
REVOKE ALL ON __control__.accepted_descriptors FROM PUBLIC;
