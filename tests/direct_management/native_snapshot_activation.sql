-- Private heap fixture. Only the supervisor may supply the snapshot witness.
CREATE TABLE __copy__.witness (
    attempt text PRIMARY KEY REFERENCES __copy__.keeper,
    rows jsonb NOT NULL CHECK (jsonb_typeof(rows)='array' AND jsonb_array_length(rows)<=32
                               AND octet_length(rows::text)<=16384)
);

CREATE TABLE __copy__.activation (
    attempt text PRIMARY KEY REFERENCES __copy__.keeper,
    generation bigint NOT NULL,
    consistent_lsn pg_lsn NOT NULL,
    row_count int NOT NULL,
    chunk_count int NOT NULL
);

CREATE FUNCTION __copy__.activate_heap(p_attempt text,p_generation bigint)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    state __copy__.progress%ROWTYPE;
    covered jsonb;
    copied jsonb;
    inserted int;
BEGIN
    IF NOT __copy__.check_attempt(p_attempt,p_generation) THEN RETURN false; END IF;
    SELECT * INTO STRICT state FROM __copy__.progress WHERE id FOR UPDATE;
    IF state.attempt IS DISTINCT FROM p_attempt OR NOT state.complete
       OR state.next_chunk NOT BETWEEN 1 AND 17 THEN
        RAISE EXCEPTION 'snapshot receipts are incomplete' USING ERRCODE='55000';
    END IF;
    IF EXISTS (SELECT FROM __copy__.activation WHERE attempt=p_attempt) THEN
        RAISE EXCEPTION 'snapshot already has an activation receipt' USING ERRCODE='55000';
    END IF;
    IF (SELECT count(*) FROM __copy__.receipts WHERE attempt=p_attempt)<>state.next_chunk OR EXISTS (
        SELECT FROM (
            SELECT *, row_number() OVER (ORDER BY chunk)-1 AS expected_chunk,
                lag(last_key) OVER (ORDER BY chunk) AS previous_key
            FROM __copy__.receipts WHERE attempt=p_attempt
        ) r
        WHERE chunk<>expected_chunk OR after_key IS DISTINCT FROM previous_key
           OR terminal IS DISTINCT FROM (chunk=state.next_chunk-1)
           OR (terminal AND row_count NOT BETWEEN 0 AND 1) OR (NOT terminal AND row_count<>2)
           OR ((last_key IS NULL) IS DISTINCT FROM (row_count=0))
           OR (last_key IS NOT NULL AND after_key IS NOT NULL AND last_key<=after_key)
           OR (last_key IS NOT NULL AND NOT EXISTS (SELECT FROM __copy__.staged s
               WHERE s.attempt=p_attempt AND s.id=last_key))
           OR row_count<>(SELECT count(*) FROM __copy__.staged s
               WHERE s.attempt=p_attempt AND (after_key IS NULL OR s.id>after_key) AND s.id<=last_key)
           OR (chunk=state.next_chunk-1 AND coalesce(last_key,after_key) IS DISTINCT FROM state.after_key)
    ) THEN
        RAISE EXCEPTION 'snapshot receipts are not contiguous' USING ERRCODE='55000';
    END IF;

    SELECT rows INTO STRICT covered FROM __copy__.witness WHERE attempt=p_attempt;
    SELECT coalesce(jsonb_agg(to_jsonb(s) ORDER BY id),'[]'::jsonb) INTO copied FROM (
        SELECT id,note FROM __copy__.staged WHERE attempt=p_attempt ORDER BY id LIMIT 33
    ) s;
    IF copied IS DISTINCT FROM covered
       OR (SELECT coalesce(sum(row_count),0) FROM __copy__.receipts WHERE attempt=p_attempt)
          <>jsonb_array_length(covered) THEN
        RAISE EXCEPTION 'staged contents do not match the snapshot witness' USING ERRCODE='55000';
    END IF;

    CREATE TABLE __copy__.mirror (id bigint PRIMARY KEY,note text NOT NULL);
    INSERT INTO __copy__.mirror SELECT id,note FROM __copy__.staged WHERE attempt=p_attempt;
    GET DIAGNOSTICS inserted = ROW_COUNT;
    INSERT INTO __copy__.activation
        SELECT p_attempt,generation,consistent_lsn,inserted,state.next_chunk
        FROM __copy__.keeper WHERE attempt=p_attempt;
    RETURN true;
END $$;
REVOKE ALL ON FUNCTION __copy__.activate_heap(text,bigint) FROM PUBLIC;
