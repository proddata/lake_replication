-- Disposable fixture loaded by the installation administrator. The installed
-- registration stays disabled, with no public or worker entry point here.
CREATE TABLE __copy__.iceberg_stage (
    attempt text PRIMARY KEY REFERENCES __copy__.activation,
    target_oid oid NOT NULL
);

CREATE TABLE __copy__.iceberg_activation (
    attempt text PRIMARY KEY REFERENCES __copy__.iceberg_stage,
    subscription_id bigint NOT NULL,
    generation bigint NOT NULL,
    consistent_lsn pg_lsn NOT NULL,
    target_oid oid NOT NULL,
    row_count int NOT NULL,
    chunk_count int NOT NULL
);

CREATE FUNCTION __copy__.stage_iceberg(p_attempt text,p_generation bigint)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    -- Reuse exact witness and chunk coverage validation before committing
    -- the private Iceberg data. The heap receipt alone cannot expose it.
    IF NOT __copy__.activate_heap(p_attempt,p_generation) THEN RETURN false; END IF;
    CREATE TABLE __copy__.source_rows_staged (id bigint NOT NULL,note text NOT NULL)
    USING iceberg WITH (catalog='postgres');
    INSERT INTO __copy__.source_rows_staged SELECT id,note FROM __copy__.mirror;
    INSERT INTO __copy__.iceberg_stage VALUES (p_attempt,'__copy__.source_rows_staged'::regclass::oid);
    RETURN true;
END $$;

CREATE FUNCTION __copy__.activate_iceberg(p_attempt text,p_generation bigint)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    reserved lake_replication.native_registration%ROWTYPE;
    sub_id bigint;
    target oid;
    expected jsonb;
    observed jsonb;
BEGIN
    SELECT subscription_id INTO STRICT sub_id FROM lake_replication.subscriptions
    WHERE subscription_name='__slot__';
    -- Use the installed service/launch/registration lock order. A real
    -- launcher cannot enter this reserved namespace during fixture cutover.
    PERFORM FROM lake_replication.service_status
    WHERE subscription_id=sub_id AND desired_state='stopped' FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'fixture subscription is not stopped' USING ERRCODE='55000'; END IF;
    PERFORM FROM lake_replication.worker_launch_config WHERE subscription_id=sub_id
      AND publication_mode='native' AND desired_state='stopped' AND config_generation=p_generation
    FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'fixture generation is not current' USING ERRCODE='55000'; END IF;
    SELECT * INTO STRICT reserved FROM lake_replication.native_registration
    WHERE subscription_id=sub_id FOR UPDATE;
    IF reserved.generation<>p_generation OR reserved.running OR reserved.slot_state<>'ready'
       OR reserved.target_schema<>'__target__' OR reserved.slot_name<>'__slot__'
       OR reserved.target_namespace IS DISTINCT FROM to_regnamespace('__target__')
       OR NOT EXISTS (SELECT FROM __copy__.keeper k WHERE k.attempt=p_attempt
                      AND k.retained_slot=reserved.slot_name AND reserved.source_tables=ARRAY[k.source]) THEN
        RAISE EXCEPTION 'fixture does not own the stopped native claim' USING ERRCODE='55000';
    END IF;
    IF EXISTS (SELECT FROM __copy__.iceberg_activation WHERE attempt=p_attempt) THEN
        RAISE EXCEPTION 'Iceberg activation already has a receipt' USING ERRCODE='55000';
    END IF;
    IF NOT __copy__.check_attempt(p_attempt,p_generation) THEN RETURN false; END IF;
    SELECT target_oid INTO STRICT target FROM __copy__.iceberg_stage WHERE attempt=p_attempt FOR UPDATE;
    IF target IS DISTINCT FROM to_regclass('__copy__.source_rows_staged')::oid THEN
        RAISE EXCEPTION 'private Iceberg staging identity changed' USING ERRCODE='55000';
    END IF;
    SELECT rows INTO STRICT expected FROM __copy__.witness WHERE attempt=p_attempt;
    SELECT coalesce(jsonb_agg(to_jsonb(s) ORDER BY id),'[]'::jsonb) INTO observed
    FROM (SELECT id,note FROM __copy__.source_rows_staged ORDER BY id LIMIT 33) s;
    IF observed IS DISTINCT FROM expected THEN
        RAISE EXCEPTION 'private Iceberg rows differ from the snapshot witness' USING ERRCODE='55000';
    END IF;
    IF NOT lake_replication.lock_insert_group_targets(ARRAY[target::regclass]) THEN
        RAISE EXCEPTION 'private target is outside the local Iceberg contract' USING ERRCODE='55000';
    END IF;

    ALTER FOREIGN TABLE __copy__.source_rows_staged SET SCHEMA __target__;
    ALTER FOREIGN TABLE __target__.source_rows_staged RENAME TO source_rows;
    PERFORM lake_replication.bind_native_targets(sub_id,ARRAY[target]);
    GRANT SELECT ON __target__.source_rows TO __reader__;
    INSERT INTO __copy__.iceberg_activation
        SELECT attempt,sub_id,generation,consistent_lsn,target,row_count,chunk_count
        FROM __copy__.activation WHERE attempt=p_attempt;
    RETURN true;
END $$;

REVOKE ALL ON ALL FUNCTIONS IN SCHEMA __copy__ FROM PUBLIC;
