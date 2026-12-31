-- The private controller owns the keeper, receipt chain and frozen stage.
-- A verifier imports the keeper's snapshot on its separate source connection.
CREATE TABLE __copy__.sealed_stage (
    attempt text PRIMARY KEY REFERENCES __copy__.keeper,
    stage_oid oid NOT NULL UNIQUE,
    stage_name text NOT NULL,
    final_chunk_count int NOT NULL CHECK (final_chunk_count > 0),
    final_key bigint,
    verified_chunks int NOT NULL DEFAULT 0 CHECK (verified_chunks <= final_chunk_count),
    verified_key bigint,
    verified_rows bigint NOT NULL DEFAULT 0,
    verified_bytes bigint NOT NULL DEFAULT 0
);

CREATE TABLE __copy__.verification_receipts (
    attempt text NOT NULL REFERENCES __copy__.sealed_stage,
    chunk int NOT NULL,
    stage_oid oid NOT NULL,
    after_key bigint,
    last_key bigint,
    row_count int NOT NULL,
    encoded_bytes int NOT NULL,
    terminal boolean NOT NULL,
    PRIMARY KEY (attempt,chunk)
);

CREATE FUNCTION __copy__.refuse_sealed_write()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF TG_RELID NOT IN ('__copy__.progress'::regclass,'__copy__.receipts'::regclass)
       OR EXISTS (SELECT FROM __copy__.sealed_stage) THEN
        RAISE EXCEPTION 'snapshot stage is sealed' USING ERRCODE='55000';
    END IF;
    RETURN NULL;
END $$;

CREATE TRIGGER seal_receipts BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE ON __copy__.receipts
FOR EACH STATEMENT EXECUTE FUNCTION __copy__.refuse_sealed_write();
CREATE TRIGGER seal_progress BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE ON __copy__.progress
FOR EACH STATEMENT EXECUTE FUNCTION __copy__.refuse_sealed_write();
ALTER TABLE __copy__.receipts ENABLE ALWAYS TRIGGER seal_receipts;
ALTER TABLE __copy__.progress ENABLE ALWAYS TRIGGER seal_progress;

CREATE FUNCTION __copy__.seal_stage(p_attempt text,p_generation bigint,p_stage regclass)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    boundary __copy__.progress%ROWTYPE;
    relation_name text;
BEGIN
    IF NOT __copy__.check_attempt(p_attempt,p_generation) THEN RETURN false; END IF;
    SELECT * INTO STRICT boundary FROM __copy__.progress WHERE id FOR UPDATE;
    IF boundary.attempt IS DISTINCT FROM p_attempt OR NOT boundary.complete
       OR boundary.next_chunk<1 THEN
        RAISE EXCEPTION 'snapshot receipts are incomplete' USING ERRCODE='55000';
    END IF;
    IF EXISTS (SELECT FROM __copy__.sealed_stage WHERE attempt=p_attempt) THEN
        RAISE EXCEPTION 'snapshot stage is already sealed' USING ERRCODE='55000';
    END IF;
    SELECT format('%I.%I',n.nspname,c.relname) INTO relation_name
    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
    WHERE c.oid=p_stage AND n.nspname='__copy__' AND c.relkind IN ('r','f')
      AND c.relowner=current_user::regrole::oid AND c.relpersistence='p'
      AND EXISTS (SELECT FROM pg_attribute WHERE attrelid=c.oid AND NOT attisdropped
                  AND attname='id' AND atttypid='bigint'::regtype AND attnotnull)
      AND EXISTS (SELECT FROM pg_attribute WHERE attrelid=c.oid AND NOT attisdropped
                  AND attname='note' AND atttypid='text'::regtype AND attnotnull);
    IF NOT FOUND THEN
        RAISE EXCEPTION 'snapshot stage identity is invalid' USING ERRCODE='55000';
    END IF;

    EXECUTE format('CREATE TRIGGER frozen_snapshot BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE ON %s
                    FOR EACH STATEMENT EXECUTE FUNCTION __copy__.refuse_sealed_write()',relation_name);
    EXECUTE format('ALTER TABLE %s ENABLE ALWAYS TRIGGER frozen_snapshot',relation_name);
    IF to_regclass(relation_name) IS DISTINCT FROM p_stage THEN
        RAISE EXCEPTION 'snapshot stage identity changed' USING ERRCODE='55000';
    END IF;
    INSERT INTO __copy__.sealed_stage (attempt,stage_oid,stage_name,final_chunk_count,final_key)
        VALUES (p_attempt,p_stage,relation_name,boundary.next_chunk,boundary.after_key);
    RETURN true;
END $$;

CREATE FUNCTION __copy__.assert_sealed_stage(p_attempt text,p_generation bigint)
RETURNS __copy__.sealed_stage LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    stage __copy__.sealed_stage%ROWTYPE;
BEGIN
    IF NOT __copy__.check_attempt(p_attempt,p_generation) THEN RETURN NULL; END IF;
    SELECT * INTO stage FROM __copy__.sealed_stage WHERE attempt=p_attempt FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'snapshot stage is not sealed' USING ERRCODE='55000';
    END IF;
    IF to_regclass(stage.stage_name)::oid IS DISTINCT FROM stage.stage_oid
       OR NOT EXISTS (SELECT FROM pg_trigger WHERE tgrelid=stage.stage_oid
                      AND tgname='frozen_snapshot' AND tgenabled='A'
                      AND tgfoid='__copy__.refuse_sealed_write()'::regprocedure) THEN
        RAISE EXCEPTION 'snapshot stage identity changed' USING ERRCODE='55000';
    END IF;
    RETURN stage;
END $$;

CREATE FUNCTION __copy__.verify_page(p_attempt text,p_generation bigint,p_chunk int,p_after bigint,p_source jsonb)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    stage __copy__.sealed_stage%ROWTYPE;
    receipt __copy__.receipts%ROWTYPE;
    staged_page jsonb;
    lookahead bigint;
    page_rows int;
    page_bytes int;
    page_last bigint;
    is_terminal boolean;
BEGIN
    stage := __copy__.assert_sealed_stage(p_attempt,p_generation);
    IF stage.attempt IS NULL THEN RETURN false; END IF;
    IF stage.verified_chunks=stage.final_chunk_count OR stage.verified_chunks IS DISTINCT FROM p_chunk
       OR stage.verified_key IS DISTINCT FROM p_after THEN
        RAISE EXCEPTION 'snapshot verification boundary changed' USING ERRCODE='55000';
    END IF;
    IF jsonb_typeof(p_source) IS DISTINCT FROM 'array' OR octet_length(p_source::text)>8192 THEN
        RAISE EXCEPTION 'snapshot verification page exceeds its bounds' USING ERRCODE='22023';
    END IF;
    page_rows := jsonb_array_length(p_source);
    IF page_rows>2 THEN
        RAISE EXCEPTION 'snapshot verification page exceeds its bounds' USING ERRCODE='22023';
    END IF;

    -- The trusted reader supplies one complete page acquired on the original
    -- snapshot. Read the sealed target independently from the same boundary.
    -- A duplicate of the last returned key would disappear when the cursor
    -- advances. Inspect the next key to catch a duplicate across that boundary.
    EXECUTE format('SELECT coalesce(jsonb_agg(jsonb_build_object(''id'',id,''note'',note) ORDER BY id)
                                    FILTER (WHERE ordinal<=2),''[]''::jsonb),
                           max(id) FILTER (WHERE ordinal=3)
        FROM (SELECT id,note,row_number() OVER (ORDER BY id) AS ordinal
              FROM %s %s ORDER BY id LIMIT 3) page',
        stage.stage_name,CASE WHEN p_after IS NULL THEN '' ELSE 'WHERE id>$1' END)
        INTO staged_page,lookahead USING p_after;
    page_last := (p_source->-1->>'id')::bigint;
    IF staged_page IS DISTINCT FROM p_source OR lookahead=page_last THEN
        RAISE EXCEPTION 'staged page differs from exported snapshot' USING ERRCODE='55000';
    END IF;
    page_bytes := octet_length(p_source::text);
    is_terminal := page_rows<2;
    SELECT * INTO receipt FROM __copy__.receipts WHERE attempt=p_attempt AND chunk=p_chunk;
    IF NOT FOUND OR (receipt.after_key,receipt.last_key,receipt.row_count,receipt.encoded_bytes,receipt.terminal)
            IS DISTINCT FROM (p_after,page_last,page_rows,page_bytes,is_terminal)
       OR is_terminal IS DISTINCT FROM (p_chunk=stage.final_chunk_count-1)
       OR (is_terminal AND (coalesce(page_last,p_after) IS DISTINCT FROM stage.final_key
           OR EXISTS (SELECT FROM __copy__.receipts WHERE attempt=p_attempt
                      AND (chunk<0 OR chunk>=stage.final_chunk_count)))) THEN
        RAISE EXCEPTION 'snapshot receipt chain differs from verified pages' USING ERRCODE='55000';
    END IF;

    INSERT INTO __copy__.verification_receipts
        VALUES (p_attempt,p_chunk,stage.stage_oid,p_after,page_last,page_rows,page_bytes,is_terminal);
    UPDATE __copy__.sealed_stage SET verified_chunks=p_chunk+1,verified_key=coalesce(page_last,p_after),
        verified_rows=verified_rows+page_rows,verified_bytes=verified_bytes+page_bytes
    WHERE attempt=p_attempt;
    RETURN true;
END $$;

REVOKE ALL ON ALL FUNCTIONS IN SCHEMA __copy__ FROM PUBLIC;
