-- Internal source-to-stage copy. The trusted controller grants the scoped
-- worker entry points explicitly while it owns the keeper connections.
CREATE TABLE lake_replication.native_resumable_copy (
    attempt_id bigint PRIMARY KEY REFERENCES lake_replication.native_snapshot_reservations(attempt_id) ON DELETE CASCADE,
    target_namespace oid NOT NULL,
    source_shape jsonb NOT NULL,
    source_descriptor jsonb NOT NULL,
    key_name name NOT NULL,
    stage_oid oid NOT NULL UNIQUE,
    retained_flush_lsn pg_lsn NOT NULL,
    page_rows integer NOT NULL CHECK (page_rows BETWEEN 1 AND 1024),
    page_bytes integer NOT NULL CHECK (page_bytes BETWEEN 1 AND 1048576),
    copy_bytes bigint NOT NULL CHECK (copy_bytes BETWEEN 1 AND 1073741824),
    expires_at timestamptz NOT NULL,
    snapshot_name text,
    consistent_lsn pg_lsn,
    attachment_epoch bigint NOT NULL DEFAULT 0,
    copier_pid integer,
    copier_start timestamptz,
    next_page bigint NOT NULL DEFAULT 0,
    after_key bigint,
    staged_bytes bigint NOT NULL DEFAULT 0,
    complete boolean NOT NULL DEFAULT false,
    CHECK ((snapshot_name IS NULL) = (consistent_lsn IS NULL)),
    CHECK ((copier_pid IS NULL) = (copier_start IS NULL))
);

CREATE TABLE lake_replication.native_resumable_receipt (
    attempt_id bigint REFERENCES lake_replication.native_resumable_copy ON DELETE CASCADE,
    page bigint,
    after_key bigint,
    last_key bigint,
    row_count integer NOT NULL,
    byte_count integer NOT NULL,
    terminal boolean NOT NULL,
    PRIMARY KEY (attempt_id,page)
);
REVOKE ALL ON lake_replication.native_resumable_copy,lake_replication.native_resumable_receipt FROM PUBLIC;

CREATE FUNCTION lake_replication.assert_resumable_target(
    registration lake_replication.native_registration,p_namespace oid
) RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM lake_replication.assert_native_target_available(registration.subscription_id,registration.target_schema);
    IF registration.target_namespace IS DISTINCT FROM p_namespace
       OR to_regnamespace(quote_ident(registration.target_schema))::oid IS DISTINCT FROM p_namespace
       OR p_namespace IS NULL
       OR EXISTS (SELECT FROM pg_class WHERE relnamespace=p_namespace)
       OR EXISTS (SELECT FROM lake_replication.native_receipt(registration.subscription_id)) THEN
        RAISE EXCEPTION 'resumable copy requires its original empty target namespace' USING ERRCODE='55000';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.assert_resumable_target(lake_replication.native_registration,oid) FROM PUBLIC;

-- This increment stages only native JSON representations of bigint and text
-- columns, with a single bigint primary key; every source relation is qualified.
CREATE FUNCTION lake_replication.resumable_source_key(p_source oid)
RETURNS name LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $$
    SELECT a.attname FROM pg_class c
    JOIN pg_index i ON i.indrelid=c.oid AND i.indisprimary AND i.indisvalid AND i.indnkeyatts=1
    JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum=i.indkey[0]
    WHERE c.oid=p_source AND c.relkind='r' AND c.relpersistence='p'
      AND NOT c.relrowsecurity AND NOT c.relforcerowsecurity
      AND a.atttypid='bigint'::regtype AND a.attnotnull
      AND NOT EXISTS (SELECT FROM pg_inherits WHERE inhrelid=c.oid OR inhparent=c.oid)
      AND NOT EXISTS (SELECT FROM pg_attribute col WHERE col.attrelid=c.oid AND col.attnum>0
                      AND NOT col.attisdropped AND (col.attgenerated<>''
                      OR col.atttypid NOT IN ('bigint'::regtype,'text'::regtype)))
$$;
REVOKE ALL ON FUNCTION lake_replication.resumable_source_key(oid) FROM PUBLIC;

CREATE FUNCTION lake_replication.reserve_resumable_copy(
    p_subscription bigint,p_generation bigint,p_guard_pid integer,p_exporter_pid integer,
    p_page_rows integer,p_page_bytes integer,p_copy_bytes bigint,p_seconds integer
) RETURNS TABLE(attempt_id bigint,exporter_slot name)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    registration lake_replication.native_registration%ROWTYPE;
    reserved record;
    source_oid oid;
    stage_name name;
    source_key name;
    shape jsonb;
    descriptor jsonb;
    retained_flush pg_lsn;
BEGIN
    PERFORM lake_replication.assert_native_worker(p_subscription,p_generation);
    SELECT * INTO STRICT registration FROM lake_replication.native_registration WHERE subscription_id=p_subscription;
    IF cardinality(registration.source_tables)<>1 OR registration.control_namespace IS NULL THEN
        RAISE EXCEPTION 'resumable copy requires prepared control and one registered source' USING ERRCODE='55000';
    END IF;
    IF (p_page_rows BETWEEN 1 AND 1024 AND p_page_bytes BETWEEN 1 AND 1048576
        AND p_copy_bytes BETWEEN p_page_bytes AND 1073741824 AND p_seconds BETWEEN 1 AND 900) IS NOT TRUE THEN
        RAISE EXCEPTION 'invalid resumable copy bounds' USING ERRCODE='22023';
    END IF;
    PERFORM lake_replication.assert_resumable_target(registration,registration.target_namespace);
    SELECT * INTO STRICT reserved FROM lake_replication.reserve_native_snapshot_internal(
        p_subscription,p_generation,p_guard_pid,registration.source_tables,p_exporter_pid,true,p_copy_bytes);
    SELECT s.confirmed_flush_lsn INTO retained_flush FROM pg_replication_slots s
    WHERE s.slot_name=registration.slot_name AND s.datoid=registration.database_oid AND s.plugin='pgoutput'
      AND NOT s.active AND NOT s.temporary AND NOT s.failover AND NOT s.synced AND s.invalidation_reason IS NULL
      AND s.restart_lsn<=s.confirmed_flush_lsn;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'resumable copy requires the retained slot' USING ERRCODE='55000';
    END IF;
    source_oid := registration.source_tables[1];
    source_key := lake_replication.resumable_source_key(source_oid);
    IF source_key IS NULL THEN
        RAISE EXCEPTION 'unsupported resumable source shape' USING ERRCODE='55000';
    END IF;
    EXECUTE format('SELECT %1$I.shape($1), %1$I.descriptor($1)', 'lake_direct_' || p_subscription)
        INTO STRICT shape,descriptor USING source_oid::regclass;
    stage_name := 'native_snapshot_stage_' || reserved.attempt_id;
    EXECUTE format('CREATE TABLE lake_replication.%I (key bigint PRIMARY KEY,row_data jsonb NOT NULL)',stage_name);
    EXECUTE format('REVOKE ALL ON lake_replication.%I FROM PUBLIC',stage_name);
    INSERT INTO lake_replication.native_resumable_copy
        (attempt_id,target_namespace,source_shape,source_descriptor,key_name,stage_oid,retained_flush_lsn,
         page_rows,page_bytes,copy_bytes,expires_at)
    VALUES (reserved.attempt_id,registration.target_namespace,shape,descriptor,source_key,
        to_regclass(format('lake_replication.%I',stage_name))::oid,retained_flush,p_page_rows,p_page_bytes,p_copy_bytes,
        clock_timestamp() + p_seconds * interval '1 second');
    RETURN QUERY SELECT reserved.attempt_id,reserved.exporter_slot;
END $$;
REVOKE ALL ON FUNCTION lake_replication.reserve_resumable_copy(bigint,bigint,integer,integer,integer,integer,bigint,integer) FROM PUBLIC;

-- Callers hold the managed service/launch/registration fences before entering.
-- Attach and stage share target and attempt lock order, including after retries.
CREATE FUNCTION lake_replication.lock_resumable_copy(p_subscription bigint,p_generation bigint,p_attempt bigint)
RETURNS lake_replication.native_resumable_copy LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    copy lake_replication.native_resumable_copy%ROWTYPE;
    reserved lake_replication.native_snapshot_reservations%ROWTYPE;
    registration lake_replication.native_registration%ROWTYPE;
    shape jsonb;
    descriptor jsonb;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'resumable copy control requires read committed' USING ERRCODE='25001';
    END IF;
    SELECT * INTO STRICT registration FROM lake_replication.native_registration WHERE subscription_id=p_subscription;
    PERFORM lake_replication.assert_resumable_target(registration,registration.target_namespace);
    SELECT * INTO reserved FROM lake_replication.native_snapshot_reservations
    WHERE subscription_id=p_subscription AND generation=p_generation AND attempt_id=p_attempt AND keeper_owned FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'resumable copy attempt changed' USING ERRCODE='42501';
    END IF;
    SELECT * INTO STRICT copy FROM lake_replication.native_resumable_copy WHERE attempt_id=p_attempt FOR UPDATE;
    IF copy.expires_at <= clock_timestamp() OR copy.target_namespace<>registration.target_namespace
       OR NOT EXISTS (SELECT FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                      WHERE c.oid=copy.stage_oid AND c.relname='native_snapshot_stage_' || p_attempt
                        AND n.nspname='lake_replication' AND c.relowner=current_user::regrole::oid) THEN
        RAISE EXCEPTION 'resumable copy time limit or identity changed' USING ERRCODE='55000';
    END IF;
    EXECUTE format('SELECT %1$I.shape($1), %1$I.descriptor($1)', 'lake_direct_' || p_subscription)
        INTO STRICT shape,descriptor USING reserved.source_tables[1]::regclass;
    IF shape IS DISTINCT FROM copy.source_shape OR descriptor IS DISTINCT FROM copy.source_descriptor
       OR lake_replication.resumable_source_key(reserved.source_tables[1]) IS DISTINCT FROM copy.key_name THEN
        RAISE EXCEPTION 'resumable copy source shape changed' USING ERRCODE='55000';
    END IF;
    IF copy.consistent_lsn IS NOT NULL THEN
        PERFORM lake_replication.assert_native_snapshot_keeper(reserved,copy.consistent_lsn);
        PERFORM FROM pg_replication_slots s
        WHERE s.slot_name=registration.slot_name AND s.datoid=reserved.database_oid AND s.plugin='pgoutput'
          AND NOT s.active AND NOT s.temporary AND NOT s.failover AND NOT s.synced AND s.invalidation_reason IS NULL
          AND s.restart_lsn<=s.confirmed_flush_lsn AND s.confirmed_flush_lsn=copy.retained_flush_lsn
          AND s.confirmed_flush_lsn<=copy.consistent_lsn;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'resumable copy lost its retained slot boundary' USING ERRCODE='55000';
        END IF;
    END IF;
    RETURN copy;
END $$;
REVOKE ALL ON FUNCTION lake_replication.lock_resumable_copy(bigint,bigint,bigint) FROM PUBLIC;

CREATE FUNCTION lake_replication.record_resumable_export(
    p_subscription bigint,p_generation bigint,p_attempt bigint,p_snapshot text,p_lsn pg_lsn
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    copy lake_replication.native_resumable_copy%ROWTYPE;
BEGIN
    PERFORM lake_replication.assert_native_worker(p_subscription,p_generation);
    copy := lake_replication.lock_resumable_copy(p_subscription,p_generation,p_attempt);
    PERFORM pg_stat_clear_snapshot();
    IF copy.snapshot_name IS NOT NULL OR p_snapshot IS NULL OR p_snapshot !~ '^[0-9A-F]+-[0-9A-F]+-[0-9]+$'
       OR p_lsn IS NULL OR p_lsn='0/0' OR NOT EXISTS (
           SELECT FROM lake_replication.native_snapshot_reservations r JOIN pg_stat_activity a
             ON (a.pid,a.backend_start)=(r.backend_pid,r.backend_started_at)
           WHERE r.attempt_id=p_attempt AND a.pid=pg_backend_pid()) THEN
        RAISE EXCEPTION 'resumable copy export must be recorded by its original controller' USING ERRCODE='55000';
    END IF;
    UPDATE lake_replication.native_resumable_copy SET snapshot_name=p_snapshot,consistent_lsn=p_lsn WHERE attempt_id=p_attempt;
    PERFORM lake_replication.lock_resumable_copy(p_subscription,p_generation,p_attempt);
END $$;
REVOKE ALL ON FUNCTION lake_replication.record_resumable_export(bigint,bigint,bigint,text,pg_lsn) FROM PUBLIC;

-- Controller-only compare-and-swap. Callers cannot choose a worker identity.
CREATE FUNCTION lake_replication.attach_resumable_copier(
    p_subscription bigint,p_generation bigint,p_attempt bigint,p_previous bigint,p_pid integer,p_start timestamptz
) RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    copy lake_replication.native_resumable_copy%ROWTYPE;
    worker oid;
    new_epoch bigint;
BEGIN
    SELECT worker_oid INTO STRICT worker FROM lake_replication.native_registration WHERE subscription_id=p_subscription;
    PERFORM lake_replication.assert_native_worker_binding(p_subscription,p_generation,worker);
    copy := lake_replication.lock_resumable_copy(p_subscription,p_generation,p_attempt);
    IF copy.attachment_epoch IS DISTINCT FROM p_previous OR copy.snapshot_name IS NULL OR copy.complete THEN
        RAISE EXCEPTION 'resumable copy attachment boundary changed' USING ERRCODE='55000';
    END IF;
    PERFORM pg_stat_clear_snapshot();
    PERFORM FROM pg_stat_activity a JOIN lake_replication.native_snapshot_reservations r ON r.attempt_id=p_attempt
    WHERE (a.pid,a.backend_start)=(p_pid,p_start) AND a.usesysid=worker AND a.datid=r.database_oid
      AND a.backend_type='client backend' AND a.pid NOT IN (r.backend_pid,r.guard_pid,r.exporter_pid);
    IF NOT FOUND THEN
        RAISE EXCEPTION 'resumable copier login or backend does not match' USING ERRCODE='42501';
    END IF;
    UPDATE lake_replication.native_resumable_copy SET attachment_epoch=attachment_epoch+1,copier_pid=p_pid,copier_start=p_start
    WHERE attempt_id=p_attempt RETURNING attachment_epoch INTO new_epoch;
    RETURN new_epoch;
END $$;
REVOKE ALL ON FUNCTION lake_replication.attach_resumable_copier(bigint,bigint,bigint,bigint,integer,timestamptz) FROM PUBLIC;

CREATE FUNCTION lake_replication.assert_resumable_copier(
    p_subscription bigint,p_generation bigint,p_attempt bigint,p_epoch bigint
) RETURNS lake_replication.native_resumable_copy LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    copy lake_replication.native_resumable_copy%ROWTYPE;
BEGIN
    PERFORM lake_replication.assert_native_worker(p_subscription,p_generation);
    copy := lake_replication.lock_resumable_copy(p_subscription,p_generation,p_attempt);
    PERFORM FROM pg_stat_activity a WHERE a.pid=pg_backend_pid() AND (a.pid,a.backend_start)=(copy.copier_pid,copy.copier_start);
    IF NOT FOUND OR copy.attachment_epoch IS DISTINCT FROM p_epoch THEN
        RAISE EXCEPTION 'resumable copier does not own this attachment' USING ERRCODE='42501';
    END IF;
    RETURN copy;
END $$;
REVOKE ALL ON FUNCTION lake_replication.assert_resumable_copier(bigint,bigint,bigint,bigint) FROM PUBLIC;

CREATE FUNCTION lake_replication.resumable_copy_boundary(p_subscription bigint,p_generation bigint,p_attempt bigint,p_epoch bigint)
RETURNS TABLE(snapshot_name text,source_table text,key_name name,next_page bigint,after_key bigint,page_rows integer,page_bytes integer,complete boolean)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE copy lake_replication.native_resumable_copy%ROWTYPE;
BEGIN
    copy := lake_replication.assert_resumable_copier(p_subscription,p_generation,p_attempt,p_epoch);
    RETURN QUERY SELECT copy.snapshot_name,format('%I.%I',n.nspname,c.relname),copy.key_name,copy.next_page,
        copy.after_key,copy.page_rows,copy.page_bytes,copy.complete
    FROM lake_replication.native_snapshot_reservations r
    JOIN pg_class c ON c.oid=r.source_tables[1] JOIN pg_namespace n ON n.oid=c.relnamespace
    WHERE r.attempt_id=p_attempt;
END $$;
REVOKE ALL ON FUNCTION lake_replication.resumable_copy_boundary(bigint,bigint,bigint,bigint) FROM PUBLIC;

CREATE FUNCTION lake_replication.stage_resumable_page(
    p_subscription bigint,p_generation bigint,p_attempt bigint,p_epoch bigint,
    p_page bigint,p_after bigint,p_rows jsonb,p_terminal boolean
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    copy lake_replication.native_resumable_copy%ROWTYPE;
    first_key bigint;
    last_key bigint;
    row_count integer;
    key_count integer;
    byte_count integer;
BEGIN
    copy := lake_replication.assert_resumable_copier(p_subscription,p_generation,p_attempt,p_epoch);
    IF current_setting('synchronous_commit')='off' THEN
        RAISE EXCEPTION 'resumable copy requires durable page commits' USING ERRCODE='25001';
    END IF;
    IF copy.complete OR copy.next_page IS DISTINCT FROM p_page OR copy.after_key IS DISTINCT FROM p_after THEN
        RAISE EXCEPTION 'resumable copy page boundary changed' USING ERRCODE='55000';
    END IF;
    IF jsonb_typeof(p_rows) IS DISTINCT FROM 'array' OR p_terminal IS NULL THEN
        RAISE EXCEPTION 'invalid resumable copy page' USING ERRCODE='22023';
    END IF;
    row_count := jsonb_array_length(p_rows);
    byte_count := octet_length(p_rows::text);
    IF row_count > copy.page_rows OR byte_count > copy.page_bytes OR (row_count=0 AND NOT p_terminal) THEN
        RAISE EXCEPTION 'resumable copy page exceeds its bounds' USING ERRCODE='22023';
    END IF;
    IF copy.staged_bytes + byte_count > copy.copy_bytes THEN
        RAISE EXCEPTION 'resumable copy exceeds its encoded byte limit' USING ERRCODE='53000';
    END IF;
    SELECT min(key),max(key),count(DISTINCT key) INTO first_key,last_key,key_count
    FROM (SELECT (item->(copy.key_name::text))::bigint AS key
          FROM jsonb_array_elements(p_rows) AS page_row(item)) keys;
    IF key_count<>row_count OR first_key<=p_after THEN
        RAISE EXCEPTION 'resumable copy page contains invalid keys' USING ERRCODE='22023';
    END IF;
    EXECUTE format('INSERT INTO %s SELECT (item->$2)::bigint,item FROM jsonb_array_elements($1) AS page_row(item)',copy.stage_oid::regclass)
        USING p_rows,copy.key_name::text;
    INSERT INTO lake_replication.native_resumable_receipt VALUES (p_attempt,p_page,p_after,last_key,row_count,byte_count,p_terminal);
    UPDATE lake_replication.native_resumable_copy SET next_page=p_page+1,after_key=coalesce(last_key,p_after),
        staged_bytes=staged_bytes+byte_count,complete=p_terminal WHERE attempt_id=p_attempt;
END $$;
REVOKE ALL ON FUNCTION lake_replication.stage_resumable_page(bigint,bigint,bigint,bigint,bigint,bigint,jsonb,boolean) FROM PUBLIC;

-- The original read stays usable after keeper loss. A page transaction that
-- waits before COMMIT must still recheck the keeper and synchronous commit.
CREATE FUNCTION lake_replication.check_resumable_page_commit()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE reserved lake_replication.native_snapshot_reservations%ROWTYPE;
BEGIN
    IF current_setting('synchronous_commit')='off' THEN
        RAISE EXCEPTION 'resumable copy requires durable page commits' USING ERRCODE='25001';
    END IF;
    SELECT * INTO STRICT reserved FROM lake_replication.native_snapshot_reservations WHERE attempt_id=NEW.attempt_id;
    PERFORM lake_replication.lock_resumable_copy(reserved.subscription_id,reserved.generation,NEW.attempt_id);
    RETURN NULL;
END $$;
REVOKE ALL ON FUNCTION lake_replication.check_resumable_page_commit() FROM PUBLIC;
CREATE CONSTRAINT TRIGGER check_resumable_page_commit
AFTER UPDATE ON lake_replication.native_resumable_copy DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW WHEN (OLD.next_page IS DISTINCT FROM NEW.next_page)
EXECUTE FUNCTION lake_replication.check_resumable_page_commit();

CREATE FUNCTION lake_replication.drop_resumable_stage()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF EXISTS (SELECT FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
               WHERE c.oid=OLD.stage_oid AND c.relname='native_snapshot_stage_' || OLD.attempt_id
                 AND n.nspname='lake_replication' AND c.relowner=current_user::regrole::oid) THEN
        EXECUTE format('DROP TABLE %s',OLD.stage_oid::regclass);
    ELSIF EXISTS (SELECT FROM pg_class WHERE oid=OLD.stage_oid) THEN
        RAISE EXCEPTION 'resumable copy stage identity changed before cleanup' USING ERRCODE='55000';
    END IF;
    RETURN OLD;
END $$;
REVOKE ALL ON FUNCTION lake_replication.drop_resumable_stage() FROM PUBLIC;
CREATE TRIGGER drop_resumable_stage BEFORE DELETE ON lake_replication.native_resumable_copy
FOR EACH ROW EXECUTE FUNCTION lake_replication.drop_resumable_stage();

-- Controller-only cleanup works after a generation change. Retain admission
-- while the original guard or exporter is still present, even if it is stale.
CREATE FUNCTION lake_replication.cleanup_resumable_copy(p_subscription bigint,p_attempt bigint)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE reserved lake_replication.native_snapshot_reservations%ROWTYPE;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'resumable copy cleanup requires read committed' USING ERRCODE='25001';
    END IF;
    SELECT * INTO reserved FROM lake_replication.native_snapshot_reservations
    WHERE subscription_id=p_subscription AND attempt_id=p_attempt AND keeper_owned FOR UPDATE;
    IF NOT FOUND THEN RETURN false; END IF;
    PERFORM pg_stat_clear_snapshot();
    IF EXISTS (SELECT FROM pg_stat_activity a WHERE (a.pid,a.backend_start) IN
        ((reserved.guard_pid,reserved.guard_started_at),(reserved.exporter_pid,reserved.exporter_started_at))) THEN
        RETURN false;
    END IF;
    DELETE FROM lake_replication.native_snapshot_reservations WHERE attempt_id=p_attempt;
    RETURN true;
END $$;
REVOKE ALL ON FUNCTION lake_replication.cleanup_resumable_copy(bigint,bigint) FROM PUBLIC;
