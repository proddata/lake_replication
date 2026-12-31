-- Private fixture template. The harness creates the isolated schema and loads
-- this before snapshot export. No functions are installed by the extension.
CREATE TABLE __copy__.progress (
    id boolean PRIMARY KEY CHECK (id),
    attempt text NOT NULL,
    next_chunk int NOT NULL DEFAULT 0,
    after_key bigint,
    complete boolean NOT NULL DEFAULT false
);

CREATE TABLE __copy__.receipts (
    attempt text NOT NULL,
    chunk int NOT NULL,
    after_key bigint,
    last_key bigint,
    row_count int NOT NULL,
    encoded_bytes int NOT NULL CHECK (encoded_bytes BETWEEN 2 AND 8192),
    terminal boolean NOT NULL,
    PRIMARY KEY (attempt, chunk)
);

CREATE TABLE __copy__.staged (
    attempt text NOT NULL,
    id bigint NOT NULL,
    note text NOT NULL,
    PRIMARY KEY (attempt, id)
);

CREATE FUNCTION __copy__.insert_staged_rows(p_attempt text,p_rows jsonb)
RETURNS void LANGUAGE sql SET search_path=pg_catalog,pg_temp AS $$
    INSERT INTO __copy__.staged (attempt,id,note)
        SELECT p_attempt,id,note FROM jsonb_to_recordset(p_rows) AS r(id bigint,note text)
$$;

CREATE FUNCTION __copy__.stage_chunk(p_attempt text,p_chunk int,p_after bigint,p_rows jsonb)
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    state __copy__.progress%ROWTYPE;
    first_key bigint;
    last_key bigint;
    rows_count int;
    keys_count int;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'snapshot chunk staging requires current read committed control state' USING ERRCODE='25001';
    END IF;
    SELECT * INTO STRICT state FROM __copy__.progress WHERE id FOR UPDATE;
    IF state.attempt IS DISTINCT FROM p_attempt OR state.complete
       OR state.next_chunk IS DISTINCT FROM p_chunk OR state.after_key IS DISTINCT FROM p_after THEN
        RAISE EXCEPTION 'unexpected snapshot attempt or chunk boundary' USING ERRCODE='55000';
    END IF;
    IF jsonb_typeof(p_rows) IS DISTINCT FROM 'array' OR octet_length(p_rows::text)>8192 THEN
        RAISE EXCEPTION 'invalid snapshot chunk' USING ERRCODE='22023';
    END IF;
    SELECT min(id),max(id),count(*),count(DISTINCT id)
    INTO first_key,last_key,rows_count,keys_count
    FROM jsonb_to_recordset(p_rows) AS r(id bigint,note text);
    IF rows_count>2 OR rows_count<>keys_count OR (p_after IS NOT NULL AND first_key<=p_after) THEN
        RAISE EXCEPTION 'snapshot chunk exceeds its key boundary or row limit' USING ERRCODE='22023';
    END IF;

    PERFORM __copy__.insert_staged_rows(p_attempt,p_rows);
    INSERT INTO __copy__.receipts (attempt,chunk,after_key,last_key,row_count,encoded_bytes,terminal)
        VALUES (p_attempt,p_chunk,p_after,last_key,rows_count,octet_length(p_rows::text),rows_count<2);
    UPDATE __copy__.progress SET next_chunk=p_chunk+1,after_key=coalesce(last_key,p_after),complete=rows_count<2
        WHERE id;
END $$;
REVOKE ALL ON FUNCTION __copy__.stage_chunk(text,int,bigint,jsonb) FROM PUBLIC;
REVOKE ALL ON FUNCTION __copy__.insert_staged_rows(text,jsonb) FROM PUBLIC;
