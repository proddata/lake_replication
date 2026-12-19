-- Combined ordinary-batch candidate for the disposable two-mirror fixture.
-- Install after install.sql and the range-validation fold function.
-- The trusted worker owns both mirrors exclusively. Streamed apply is separate.
CREATE OR REPLACE FUNCTION lake_direct.publish(
    p_previous pg_lsn, p_commit pg_lsn, p_end pg_lsn, p_changes jsonb,
    p_transactions bigint DEFAULT 1)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,lake_direct AS $$
DECLARE
    state lake_direct.stream%ROWTYPE;
    mode text := current_setting('lake_direct.fold_mode', true);
    receipt text;
    reduced jsonb;
    expected_rows bigint;
BEGIN
    IF NOT (SELECT rolsuper FROM pg_roles WHERE rolname=current_user)
       OR mode IS NULL OR mode NOT IN ('folded','grouped') THEN
        RAISE EXCEPTION 'explicit private fold mode and superuser required';
    END IF;
    SELECT * INTO STRICT state FROM lake_direct.stream WHERE id=1 FOR UPDATE;
    IF state.system_identifier<>(pg_control_system()).system_identifier::text
       OR state.database_oid<>(SELECT oid FROM pg_database WHERE datname=current_database())
       OR state.timeline<>(pg_control_checkpoint()).timeline_id THEN
        RAISE EXCEPTION 'source identity or timeline changed';
    END IF;
    IF p_previous IS NULL OR p_commit IS NULL OR p_end IS NULL
       OR p_previous>p_commit OR p_commit>=p_end
       OR p_transactions IS NULL OR p_transactions NOT BETWEEN 1 AND 32
       OR jsonb_typeof(p_changes) IS DISTINCT FROM 'array'
       OR jsonb_array_length(p_changes)>4096 OR octet_length(p_changes::text)>8388608 THEN
        RAISE EXCEPTION 'invalid or oversized direct batch';
    END IF;
    -- Bind the entire original ordinary request. Canceled changes also matter.
    receipt := 'fold-v1:' || encode(sha256(convert_to(jsonb_build_array(
        p_previous,p_commit,p_end,p_transactions,p_changes)::text,'UTF8')), 'hex');
    IF p_end=state.published_lsn AND state.last_digest=receipt THEN RETURN false; END IF;
    IF p_previous<>state.published_lsn OR p_end<=state.published_lsn THEN
        RAISE EXCEPTION 'stale or conflicting publication boundary';
    END IF;

    LOCK TABLE lake_direct.mapping IN SHARE MODE;
    -- Reuse native target eligibility, relation locks and frozen shape checks
    -- before reading any initial counts, even if every effect cancels.
    PERFORM lake_direct.apply_payload('[]'::jsonb);
    IF (SELECT count(*) FROM lake_direct.mapping) <> 2 OR EXISTS (
        SELECT FROM lake_direct.mapping m JOIN pg_class s ON s.oid=m.source_relation
        WHERE s.relkind<>'r' OR s.relreplident<>'d' OR s.relispartition OR s.relhassubclass
           OR m.descriptor IS DISTINCT FROM lake_direct.descriptor(m.source_relation)
           OR NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid=s.oid AND contype='p'
                          AND conkey=ARRAY[1]::smallint[] AND NOT condeferrable)
           OR EXISTS (SELECT FROM unnest(ARRAY[m.source_relation,m.destination_relation]) r
                      WHERE (SELECT array_agg(attname::text || '/' || atttypid::text ORDER BY attnum)
                             FROM pg_attribute WHERE attrelid=r AND attnum>0)
                            IS DISTINCT FROM ARRAY['id/20','note/25'])
    ) THEN RAISE EXCEPTION 'unsupported folding fixture'; END IF;

    SELECT plan.effects, plan.expected_rows INTO STRICT reduced, expected_rows
    FROM lake_direct.plan_changes(p_changes, mode = 'grouped') AS plan;
    IF lake_direct.apply_payload(reduced) IS DISTINCT FROM expected_rows THEN
        RAISE EXCEPTION 'unexpected folded row count';
    END IF;
    UPDATE lake_direct.stream SET published_lsn=p_end,last_digest=receipt,
        commits=commits+p_transactions,publications=publications+1,
        replay_lsn=CASE WHEN replay_lsn IS NULL THEN NULL ELSE p_end END WHERE id=1;
    RETURN true;
END $$;
