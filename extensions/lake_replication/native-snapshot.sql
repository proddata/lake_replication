CREATE TABLE lake_replication.native_snapshot_limits (
    id boolean PRIMARY KEY CHECK (id),
    max_active_copies integer CHECK (max_active_copies >= 0),
    max_copy_bytes bigint CHECK (max_copy_bytes >= 0),
    max_total_copy_bytes bigint CHECK (max_total_copy_bytes >= 0)
);
INSERT INTO lake_replication.native_snapshot_limits (id) VALUES (true);

CREATE TABLE lake_replication.native_snapshot_reservations (
    subscription_id bigint PRIMARY KEY REFERENCES lake_replication.native_registration ON DELETE CASCADE,
    attempt_id bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    generation bigint NOT NULL,
    database_oid oid NOT NULL,
    backend_pid integer NOT NULL,
    backend_started_at timestamptz NOT NULL,
    guard_pid integer NOT NULL CHECK (guard_pid <> backend_pid),
    guard_started_at timestamptz NOT NULL,
    guard_virtual_transaction text NOT NULL,
    exporter_pid integer NOT NULL CHECK (exporter_pid <> backend_pid AND exporter_pid <> guard_pid),
    exporter_started_at timestamptz NOT NULL,
    exporter_slot name GENERATED ALWAYS AS
        (('lake_direct_copy_' || database_oid::text || '_' || attempt_id::text)::name) STORED,
    source_tables oid[] NOT NULL CHECK (cardinality(source_tables) BETWEEN 1 AND 32),
    estimated_copy_bytes bigint NOT NULL CHECK (estimated_copy_bytes >= 0)
);
REVOKE ALL ON lake_replication.native_snapshot_limits, lake_replication.native_snapshot_reservations FROM PUBLIC;

-- Reserved for the internal resumable controller. Keep invalidation after
-- releasing the reservation so a late request can identify its old attempt.
CREATE TABLE lake_replication.native_snapshot_keepers (
    attempt_id bigint PRIMARY KEY,
    subscription_id bigint NOT NULL REFERENCES lake_replication.native_registration ON DELETE CASCADE,
    generation bigint NOT NULL,
    slot_name name NOT NULL,
    snapshot_name text,
    consistent_lsn pg_lsn,
    exporter_virtual_transaction text,
    copier_epoch bigint NOT NULL DEFAULT 0 CHECK (copier_epoch >= 0),
    copier_login oid,
    copier_pid integer,
    copier_started_at timestamptz,
    invalidation_reason text,
    admitted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    activated boolean NOT NULL DEFAULT false,
    released_at timestamptz,
    dispatch_verified_at timestamptz,
    CHECK (dispatch_verified_at IS NULL OR (activated AND released_at IS NOT NULL)),
    -- DROP removes the launch row before calling pg_drop_replication_slot.
    -- Pin it through reconciliation, including when a stopped generation still
    -- owns live backends. RESTRICT fails before any nontransactional slot drop.
    pinned_launch bigint GENERATED ALWAYS AS
        (CASE WHEN released_at IS NULL THEN subscription_id END) STORED
        REFERENCES lake_replication.worker_launch_config(subscription_id) ON DELETE RESTRICT,
    CHECK ((snapshot_name IS NULL) = (consistent_lsn IS NULL)),
    CHECK ((snapshot_name IS NULL) = (exporter_virtual_transaction IS NULL)),
    CHECK ((copier_epoch=0) = (copier_login IS NULL)
       AND (copier_epoch=0) = (copier_pid IS NULL)
       AND (copier_epoch=0) = (copier_started_at IS NULL)
       AND (copier_epoch=0 OR snapshot_name IS NOT NULL)),
    CHECK (NOT activated OR (consistent_lsn IS NOT NULL AND invalidation_reason IS NULL)),
    CHECK (released_at IS NULL OR invalidation_reason IS NOT NULL OR activated)
);
REVOKE ALL ON lake_replication.native_snapshot_keepers FROM PUBLIC;

CREATE TABLE lake_replication.native_snapshot_copy_progress (
    attempt_id bigint NOT NULL REFERENCES lake_replication.native_snapshot_keepers ON DELETE CASCADE,
    source_relation oid NOT NULL,
    stage_relation oid NOT NULL UNIQUE,
    stage_name name NOT NULL UNIQUE,
    key_column name NOT NULL,
    source_definition jsonb NOT NULL,
    max_rows bigint NOT NULL CHECK (max_rows > 0),
    max_encoded_bytes bigint NOT NULL CHECK (max_encoded_bytes >= 2),
    staged_rows bigint NOT NULL DEFAULT 0 CHECK (staged_rows BETWEEN 0 AND max_rows),
    staged_bytes bigint NOT NULL DEFAULT 0 CHECK (staged_bytes BETWEEN 0 AND max_encoded_bytes),
    next_chunk bigint NOT NULL DEFAULT 0 CHECK (next_chunk >= 0),
    after_key bigint,
    complete boolean NOT NULL DEFAULT false,
    verification_stage_node oid,
    verified_next_chunk bigint NOT NULL DEFAULT 0 CHECK (verified_next_chunk BETWEEN 0 AND next_chunk),
    verified_after_key bigint,
    verified_rows bigint NOT NULL DEFAULT 0 CHECK (verified_rows BETWEEN 0 AND staged_rows),
    verified_bytes bigint NOT NULL DEFAULT 0 CHECK (verified_bytes BETWEEN 0 AND staged_bytes),
    verified_copier_epoch bigint NOT NULL DEFAULT 0 CHECK (verified_copier_epoch >= 0),
    verified boolean GENERATED ALWAYS AS
        (verification_stage_node IS NOT NULL AND complete AND verified_next_chunk=next_chunk
            AND verified_rows=staged_rows AND verified_bytes=staged_bytes
            AND verified_after_key IS NOT DISTINCT FROM after_key) STORED,
    PRIMARY KEY (attempt_id,source_relation),
    CHECK (verification_stage_node IS NULL OR (complete AND next_chunk>0))
);

-- Meter the actual encoded input of all live resumable stages in this database.
-- Keep this counter independent of the admission lock and filesystem sampling.
CREATE TABLE lake_replication.native_staging_budget (
    id boolean PRIMARY KEY CHECK (id),
    max_staged_bytes bigint CHECK (max_staged_bytes >= 0),
    staged_bytes bigint NOT NULL CHECK (staged_bytes >= 0 AND staged_bytes <= max_staged_bytes)
);
INSERT INTO lake_replication.native_staging_budget VALUES (true,NULL,0);
REVOKE ALL ON lake_replication.native_staging_budget FROM PUBLIC;
GRANT SELECT ON lake_replication.native_staging_budget TO lake_replication_admin;

CREATE FUNCTION lake_replication.set_native_staging_limit(p_max_staged_bytes bigint)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_max_staged_bytes < 0 THEN
        RAISE EXCEPTION 'native staging limit must be nonnegative' USING ERRCODE='22023';
    END IF;
    UPDATE lake_replication.native_staging_budget SET max_staged_bytes=p_max_staged_bytes
    WHERE id AND (p_max_staged_bytes IS NULL OR staged_bytes <= p_max_staged_bytes);
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native staging limit below current staged bytes' USING ERRCODE='53000';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.set_native_staging_limit(bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.set_native_staging_limit(bigint) TO lake_replication_admin;

CREATE FUNCTION lake_replication.account_native_staging()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    delta bigint := 0;
BEGIN
    IF TG_OP <> 'INSERT' THEN delta := -OLD.staged_bytes; END IF;
    IF TG_OP <> 'DELETE' THEN delta := delta + NEW.staged_bytes; END IF;
    IF delta <> 0 THEN
        -- Recheck the latest committed balance under the row lock. Abandoned
        -- stages retain their charge until reconciliation deletes progress.
        UPDATE lake_replication.native_staging_budget SET staged_bytes=staged_bytes+delta
        WHERE id AND (max_staged_bytes IS NULL OR delta <= max_staged_bytes-staged_bytes);
        IF NOT FOUND THEN
            RAISE EXCEPTION 'database native staging limit exceeded' USING ERRCODE='53000';
        END IF;
    END IF;
    RETURN NULL;
END $$;
REVOKE ALL ON FUNCTION lake_replication.account_native_staging() FROM PUBLIC;
CREATE TRIGGER account_native_staging
AFTER INSERT OR UPDATE OF staged_bytes OR DELETE ON lake_replication.native_snapshot_copy_progress
FOR EACH ROW EXECUTE FUNCTION lake_replication.account_native_staging();

CREATE TABLE lake_replication.native_snapshot_chunk_receipts (
    attempt_id bigint NOT NULL,
    source_relation oid NOT NULL,
    chunk bigint NOT NULL CHECK (chunk >= 0),
    after_key bigint,
    last_key bigint,
    row_count integer NOT NULL CHECK (row_count BETWEEN 0 AND 1024),
    encoded_bytes integer NOT NULL CHECK (encoded_bytes BETWEEN 2 AND 1048576),
    terminal boolean NOT NULL,
    copier_epoch bigint NOT NULL CHECK (copier_epoch > 0),
    PRIMARY KEY (attempt_id,source_relation,chunk),
    FOREIGN KEY (attempt_id,source_relation)
        REFERENCES lake_replication.native_snapshot_copy_progress ON DELETE CASCADE,
    CHECK ((last_key IS NULL) = (row_count = 0)),
    CHECK (last_key IS NOT NULL OR terminal),
    CHECK (after_key IS NULL OR last_key IS NULL OR last_key > after_key)
);
REVOKE ALL ON lake_replication.native_snapshot_copy_progress,
    lake_replication.native_snapshot_chunk_receipts FROM PUBLIC;

CREATE TABLE lake_replication.native_snapshot_activations (
    attempt_id bigint NOT NULL REFERENCES lake_replication.native_snapshot_keepers ON DELETE CASCADE,
    subscription_id bigint NOT NULL REFERENCES lake_replication.native_registration ON DELETE CASCADE,
    generation bigint NOT NULL,
    system_identifier numeric(20,0) NOT NULL,
    database_oid oid NOT NULL,
    timeline bigint NOT NULL,
    slot_name name NOT NULL,
    source_relation oid NOT NULL,
    target_namespace oid NOT NULL,
    target_relation oid NOT NULL,
    published_lsn pg_lsn NOT NULL,
    replay_lsn pg_lsn NOT NULL CHECK (replay_lsn=published_lsn),
    copied_rows bigint NOT NULL,
    copied_bytes bigint NOT NULL,
    PRIMARY KEY (attempt_id,source_relation),
    UNIQUE (subscription_id,source_relation),
    UNIQUE (subscription_id,target_relation)
);
REVOKE ALL ON lake_replication.native_snapshot_activations FROM PUBLIC;

CREATE FUNCTION lake_replication.active_native_snapshots()
RETURNS SETOF lake_replication.native_snapshot_reservations
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT r.* FROM lake_replication.native_snapshot_reservations r
    WHERE EXISTS (SELECT FROM pg_stat_activity a
                  WHERE (a.pid,a.backend_start)=(r.backend_pid,r.backend_started_at))
       OR EXISTS (SELECT FROM lake_replication.native_snapshot_keepers k WHERE k.attempt_id=r.attempt_id)
$$;
REVOKE ALL ON FUNCTION lake_replication.active_native_snapshots() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.active_native_snapshots() TO lake_replication_admin;
CREATE VIEW lake_replication.native_snapshot_status AS SELECT * FROM lake_replication.active_native_snapshots();
REVOKE ALL ON lake_replication.native_snapshot_status FROM PUBLIC;
GRANT SELECT ON lake_replication.native_snapshot_status TO lake_replication_admin;

CREATE FUNCTION lake_replication.set_native_snapshot_limits(
    p_max_active_copies integer, p_max_copy_bytes bigint, p_max_total_copy_bytes bigint
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    active_copies bigint;
    largest_copy bigint;
    copied_bytes numeric;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'native snapshot configuration requires read committed' USING ERRCODE='25001';
    END IF;
    IF p_max_active_copies < 0 OR p_max_copy_bytes < 0 OR p_max_total_copy_bytes < 0 THEN
        RAISE EXCEPTION 'native snapshot limits must be nonnegative' USING ERRCODE='22023';
    END IF;
    UPDATE lake_replication.native_snapshot_limits SET max_active_copies=p_max_active_copies,
        max_copy_bytes=p_max_copy_bytes,max_total_copy_bytes=p_max_total_copy_bytes WHERE id;
    PERFORM pg_stat_clear_snapshot();
    SELECT count(*),max(estimated_copy_bytes),coalesce(sum(estimated_copy_bytes),0)
    INTO active_copies,largest_copy,copied_bytes FROM lake_replication.native_snapshot_status;
    IF active_copies > p_max_active_copies OR largest_copy > p_max_copy_bytes
       OR copied_bytes > p_max_total_copy_bytes THEN
        RAISE EXCEPTION 'native snapshot limits are below active reservations' USING ERRCODE='53000';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.set_native_snapshot_limits(integer,bigint,bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.set_native_snapshot_limits(integer,bigint,bigint) TO lake_replication_admin;

-- All source relation locks must belong to one transaction of the bound
-- worker's independent guard backend. A reconnected or re-used guard cannot
-- establish that the locks were held continuously from before snapshot export.
CREATE FUNCTION lake_replication.native_snapshot_source_guard(
    p_pid integer, p_database oid, p_worker oid, p_source_tables oid[]
) RETURNS TABLE (backend_started_at timestamptz, virtual_transaction text)
LANGUAGE sql VOLATILE SET search_path=pg_catalog,pg_temp AS $$
    SELECT a.backend_start,l.virtualtransaction
    FROM pg_stat_activity a JOIN pg_locks l ON l.pid=a.pid AND l.database=a.datid
    WHERE a.pid=p_pid AND a.datid=p_database AND a.usesysid=p_worker
      AND l.locktype='relation' AND l.mode='AccessShareLock' AND l.granted
      AND l.relation=ANY(p_source_tables)
    GROUP BY a.backend_start,l.virtualtransaction
    HAVING p_source_tables <@ array_agg(l.relation)
$$;
REVOKE ALL ON FUNCTION lake_replication.native_snapshot_source_guard(integer,oid,oid,oid[]) FROM PUBLIC;

CREATE FUNCTION lake_replication.native_snapshot_exporter_matches(
    p_reservation lake_replication.native_snapshot_reservations, p_lsn pg_lsn
) RETURNS boolean LANGUAGE sql VOLATILE SET search_path=pg_catalog,pg_temp AS $$
    SELECT EXISTS (
        SELECT FROM pg_stat_activity a
        JOIN lake_replication.source_connections c ON c.subscription_id=p_reservation.subscription_id
        JOIN pg_replication_slots s ON s.datoid=a.datid AND s.slot_name=p_reservation.exporter_slot
        WHERE a.pid=p_reservation.exporter_pid AND a.backend_start=p_reservation.exporter_started_at
          AND a.datid=p_reservation.database_oid AND a.usename=c.source_user AND a.backend_type='walsender'
          AND a.application_name='lake_direct_snapshot_owner' AND s.active_pid=a.pid
          AND s.temporary AND s.plugin='pgoutput' AND s.invalidation_reason IS NULL
          AND s.confirmed_flush_lsn=p_lsn AND s.restart_lsn<=p_lsn
    )
$$;
REVOKE ALL ON FUNCTION lake_replication.native_snapshot_exporter_matches(
    lake_replication.native_snapshot_reservations,pg_lsn) FROM PUBLIC;

CREATE FUNCTION lake_replication.reserve_native_snapshot(
    p_subscription bigint, p_generation bigint, p_guard_pid integer, p_guarded_tables oid[], p_exporter_pid integer
)
RETURNS TABLE (estimated_copy_bytes bigint, exporter_slot name)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    limits lake_replication.native_snapshot_limits%ROWTYPE;
    registration lake_replication.native_registration%ROWTYPE;
    active_copies bigint;
    reserved_bytes numeric;
    estimate bigint;
    source_tables oid[];
    backend_started_at timestamptz;
    exporter_started_at timestamptz;
    source_guard record;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'native snapshot admission requires read committed' USING ERRCODE='25001';
    END IF;
    PERFORM lake_replication.assert_native_worker(p_subscription,p_generation);
    SELECT * INTO STRICT registration FROM lake_replication.native_registration
    WHERE subscription_id=p_subscription;
    -- A valid registration may have reserved a pre-existing empty schema.
    -- The receipt, rather than the namespace OID, distinguishes activation.
    IF registration.slot_state <> 'ready' OR EXISTS (
        SELECT FROM lake_replication.native_receipt(p_subscription)) THEN
        RAISE EXCEPTION 'native snapshot is not pending' USING ERRCODE='55000';
    END IF;

    -- Serialize configuration and admissions. Admission is committed on the
    -- copy backend before importing the exported repeatable-read snapshot.
    SELECT * INTO STRICT limits FROM lake_replication.native_snapshot_limits WHERE id FOR UPDATE;
    PERFORM pg_stat_clear_snapshot();
    DELETE FROM lake_replication.native_snapshot_reservations r WHERE NOT EXISTS (
        SELECT FROM lake_replication.native_snapshot_status a WHERE a.subscription_id=r.subscription_id);
    IF EXISTS (SELECT FROM lake_replication.native_snapshot_reservations WHERE subscription_id=p_subscription) THEN
        RAISE EXCEPTION 'native snapshot already has an active reservation' USING ERRCODE='53000';
    END IF;
    SELECT count(*),coalesce(sum(r.estimated_copy_bytes),0) INTO active_copies,reserved_bytes
    FROM lake_replication.native_snapshot_reservations r;
    IF active_copies >= limits.max_active_copies THEN
        RAISE EXCEPTION 'native snapshot concurrent copy limit reached' USING ERRCODE='53000';
    END IF;
    SELECT array_agg(c.oid ORDER BY c.oid), coalesce(sum(pg_table_size(c.oid)),0)::bigint INTO source_tables,estimate
    FROM pg_publication p JOIN pg_publication_rel pr ON pr.prpubid=p.oid
    JOIN pg_class c ON c.oid=pr.prrelid
    WHERE p.oid=registration.publication_oid AND p.pubname=registration.publication AND c.relkind='r';
    IF coalesce(cardinality(source_tables),0) NOT BETWEEN 1 AND 32 THEN
        RAISE EXCEPTION 'native snapshot has an invalid source table count' USING ERRCODE='55000';
    END IF;
    IF source_tables IS DISTINCT FROM registration.source_tables
       OR source_tables IS DISTINCT FROM p_guarded_tables OR p_guard_pid=pg_backend_pid() THEN
        RAISE EXCEPTION 'native snapshot source protection does not match its publication' USING ERRCODE='55000';
    END IF;
    SELECT * INTO source_guard FROM lake_replication.native_snapshot_source_guard(
        p_guard_pid,registration.database_oid,registration.worker_oid,source_tables);
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native snapshot source protection does not match its publication' USING ERRCODE='55000';
    END IF;
    SELECT a.backend_start INTO exporter_started_at FROM pg_stat_activity a
    JOIN lake_replication.source_connections c ON c.subscription_id=p_subscription
    WHERE a.pid=p_exporter_pid AND a.datid=registration.database_oid AND a.usename=c.source_user
      AND a.backend_type='walsender' AND a.application_name='lake_direct_snapshot_owner'
      AND NOT EXISTS (SELECT FROM pg_replication_slots s WHERE s.active_pid=a.pid);
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native snapshot exporter does not match its source connection' USING ERRCODE='55000';
    END IF;
    IF estimate > limits.max_copy_bytes OR estimate + reserved_bytes > limits.max_total_copy_bytes THEN
        RAISE EXCEPTION 'native snapshot estimated copy work exceeds configured limits' USING ERRCODE='53000';
    END IF;
    SELECT a.backend_start INTO STRICT backend_started_at FROM pg_stat_activity a WHERE a.pid=pg_backend_pid();
    RETURN QUERY INSERT INTO lake_replication.native_snapshot_reservations AS r (subscription_id,generation,database_oid,
        backend_pid,backend_started_at,guard_pid,guard_started_at,guard_virtual_transaction,
        exporter_pid,exporter_started_at,source_tables,estimated_copy_bytes)
        VALUES (p_subscription,p_generation,registration.database_oid,pg_backend_pid(),backend_started_at,p_guard_pid,
            source_guard.backend_started_at,source_guard.virtual_transaction,p_exporter_pid,
            exporter_started_at,source_tables,estimate)
        RETURNING r.estimated_copy_bytes,r.exporter_slot;
END $$;
REVOKE ALL ON FUNCTION lake_replication.reserve_native_snapshot(bigint,bigint,integer,oid[],integer) FROM PUBLIC;

-- The trusted bootstrap wrapper checks the authenticated worker first. Keep
-- this private so no caller can use the guard as a substitute for that fence.
CREATE FUNCTION lake_replication.assert_native_snapshot_reservation(
    p_subscription bigint,p_generation bigint,p_lsn pg_lsn
) RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    reservation lake_replication.native_snapshot_reservations%ROWTYPE;
    registration lake_replication.native_registration%ROWTYPE;
BEGIN
    PERFORM pg_stat_clear_snapshot();
    SELECT r.* INTO reservation FROM lake_replication.native_snapshot_reservations r
    JOIN pg_stat_activity a ON (a.pid,a.backend_start)=(r.backend_pid,r.backend_started_at)
    WHERE r.subscription_id=p_subscription AND r.generation=p_generation AND r.backend_pid=pg_backend_pid()
      AND NOT EXISTS (SELECT FROM lake_replication.native_snapshot_keepers k WHERE k.attempt_id=r.attempt_id);
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native bootstrap requires its own snapshot reservation' USING ERRCODE='42501';
    END IF;

    SELECT * INTO STRICT registration FROM lake_replication.native_registration
    WHERE subscription_id=p_subscription;
    IF reservation.database_oid IS DISTINCT FROM registration.database_oid
       OR reservation.source_tables IS DISTINCT FROM registration.source_tables
       OR reservation.source_tables IS DISTINCT FROM ARRAY(
           SELECT pr.prrelid FROM pg_publication_rel pr JOIN pg_publication p ON p.oid=pr.prpubid
           WHERE p.oid=registration.publication_oid AND p.pubname=registration.publication ORDER BY pr.prrelid) THEN
        RAISE EXCEPTION 'native snapshot source protection does not match its publication' USING ERRCODE='55000';
    END IF;
    PERFORM FROM lake_replication.native_snapshot_source_guard(reservation.guard_pid,
        registration.database_oid,registration.worker_oid,reservation.source_tables) g
    WHERE g.backend_started_at=reservation.guard_started_at
      AND g.virtual_transaction=reservation.guard_virtual_transaction;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native snapshot source guard transaction was lost' USING ERRCODE='55000';
    END IF;
    IF NOT lake_replication.native_snapshot_exporter_matches(reservation,p_lsn) THEN
        RAISE EXCEPTION 'native snapshot exporter or export boundary was lost' USING ERRCODE='55000';
    END IF;
    RETURN reservation.attempt_id;
END $$;
REVOKE ALL ON FUNCTION lake_replication.assert_native_snapshot_reservation(bigint,bigint,pg_lsn) FROM PUBLIC;

CREATE FUNCTION lake_replication.guard_native_snapshot_stage()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    sealed_node oid;
BEGIN
    SELECT verification_stage_node INTO sealed_node FROM lake_replication.native_snapshot_copy_progress
    WHERE stage_relation=TG_RELID FOR UPDATE;
    IF sealed_node IS NOT NULL THEN
        RAISE EXCEPTION 'native snapshot stage is sealed' USING ERRCODE='55000';
    END IF;
    RETURN NULL;
END $$;
REVOKE ALL ON FUNCTION lake_replication.guard_native_snapshot_stage() FROM PUBLIC;

CREATE FUNCTION lake_replication.native_snapshot_source_definition(p_source oid)
RETURNS TABLE (key_column name, definition jsonb)
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $$
    SELECT k.attname,jsonb_build_array(n.nspname,c.relname,k.attname,(
        SELECT jsonb_agg(jsonb_build_array(a.attnum,a.attname,a.atttypid,a.atttypmod,a.attnotnull) ORDER BY a.attnum)
        FROM pg_attribute a WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped))
    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
    JOIN pg_index i ON i.indrelid=c.oid
    JOIN pg_attribute k ON k.attrelid=c.oid AND k.attnum=i.indkey[0]
    WHERE c.oid=p_source AND c.relkind='r' AND c.relpersistence='p' AND c.relreplident='d'
      AND NOT c.relrowsecurity AND NOT c.relforcerowsecurity
      AND NOT EXISTS (SELECT FROM pg_inherits WHERE inhrelid=c.oid OR inhparent=c.oid)
      AND i.indisprimary AND i.indisvalid AND i.indisready AND i.indnkeyatts=1
      AND k.attnotnull AND k.atttypid IN ('smallint'::regtype,'integer'::regtype,'bigint'::regtype)
      AND NOT EXISTS (
          SELECT FROM pg_attribute a JOIN pg_type t ON t.oid=a.atttypid
          WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
            AND (a.atttypid NOT IN ('boolean'::regtype,'smallint'::regtype,'integer'::regtype,
                                     'bigint'::regtype,'text'::regtype)
                 OR a.attcollation<>t.typcollation OR a.attgenerated<>'' OR a.attidentity<>''))
$$;
REVOKE ALL ON FUNCTION lake_replication.native_snapshot_source_definition(oid) FROM PUBLIC;

CREATE FUNCTION lake_replication.admit_native_snapshot_keepers(
    p_subscription bigint,p_generation bigint,p_guard_pid integer,p_sources oid[],p_exporter_pid integer,
    p_max_rows bigint DEFAULT 100000,p_max_encoded_bytes bigint DEFAULT 67108864
) RETURNS TABLE (attempt_id bigint,exporter_slot name)
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    reservation lake_replication.native_snapshot_reservations%ROWTYPE;
    keeper lake_replication.native_snapshot_keepers%ROWTYPE;
    registration lake_replication.native_registration%ROWTYPE;
    failure text;
    p_source oid;
    source_definition record;
    stage_name name;
    stage_qualified text;
BEGIN
    -- Reject budgets we cannot activate before reserving a slot or heap.
    IF p_max_rows IS NULL OR p_max_rows NOT BETWEEN 1 AND 250000
       OR p_max_encoded_bytes IS NULL OR p_max_encoded_bytes NOT BETWEEN 2 AND 134217728 THEN
        RAISE EXCEPTION 'invalid native snapshot staging limits' USING ERRCODE='22023';
    END IF;
    -- Ordinary admission already serializes subscription, slot and capacity
    -- readiness checks. Install the keeper before export starts.
    PERFORM lake_replication.reserve_native_snapshot(
        p_subscription,p_generation,p_guard_pid,p_sources,p_exporter_pid);
    SELECT r.* INTO STRICT reservation FROM lake_replication.native_snapshot_reservations r
    WHERE r.subscription_id=p_subscription;
    SELECT * INTO STRICT registration FROM lake_replication.native_registration WHERE subscription_id=p_subscription;
    INSERT INTO lake_replication.native_snapshot_keepers AS k (attempt_id,subscription_id,generation,slot_name)
    VALUES (reservation.attempt_id,p_subscription,p_generation,registration.slot_name)
    RETURNING k.* INTO keeper;
    failure := lake_replication.native_snapshot_keeper_failure(reservation,keeper,registration,NULL);
    IF failure IS NOT NULL THEN
        RAISE EXCEPTION 'native snapshot keeper admission lost %',failure USING ERRCODE='55000';
    END IF;

    PERFORM lake_replication.assert_native_keeper_headroom(keeper.slot_name);
    IF (SELECT count(DISTINCT relname) FROM pg_class WHERE oid=ANY(p_sources)) <> cardinality(p_sources) THEN
        RAISE EXCEPTION 'native snapshot target names must be distinct' USING ERRCODE='55000';
    END IF;
    FOREACH p_source IN ARRAY reservation.source_tables LOOP
        SELECT * INTO source_definition FROM lake_replication.native_snapshot_source_definition(p_source);
        IF NOT FOUND THEN
            RAISE EXCEPTION 'source table is outside the native snapshot keeper subset' USING ERRCODE='55000';
        END IF;
        stage_name := 'native_snapshot_stage_' || reservation.attempt_id
            || CASE WHEN cardinality(p_sources)>1 THEN '_' || p_source ELSE '' END;
        stage_qualified := format('lake_replication.%I',stage_name);
        EXECUTE format('CREATE TABLE %s (LIKE %s, PRIMARY KEY (%I)) USING heap',
            stage_qualified,p_source::regclass,source_definition.key_column);
        IF EXISTS (
            SELECT FROM pg_class c, LATERAL aclexplode(c.relacl) acl
            WHERE c.oid=stage_qualified::regclass AND acl.grantee<>c.relowner
        ) THEN
            RAISE EXCEPTION 'native snapshot stage must have private access' USING ERRCODE='42501';
        END IF;
        INSERT INTO lake_replication.native_snapshot_copy_progress
            (attempt_id,source_relation,stage_relation,stage_name,key_column,source_definition,max_rows,max_encoded_bytes)
        VALUES (reservation.attempt_id,p_source,stage_qualified::regclass,stage_name,
            source_definition.key_column,source_definition.definition,p_max_rows,p_max_encoded_bytes);
        EXECUTE format('CREATE TRIGGER native_snapshot_sealed_stage
            BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE ON %s
            FOR EACH STATEMENT EXECUTE FUNCTION lake_replication.guard_native_snapshot_stage()',stage_qualified);
        EXECUTE format('ALTER TABLE %s ENABLE ALWAYS TRIGGER native_snapshot_sealed_stage',stage_qualified);
    END LOOP;
    RETURN QUERY SELECT reservation.attempt_id,reservation.exporter_slot;
END $$;
REVOKE ALL ON FUNCTION lake_replication.admit_native_snapshot_keepers(
    bigint,bigint,integer,oid[],integer,bigint,bigint) FROM PUBLIC;

-- Keep the scalar controller contract strict for existing single-heap callers.
CREATE FUNCTION lake_replication.admit_native_snapshot_keeper(
    p_subscription bigint,p_generation bigint,p_guard_pid integer,p_source oid,p_exporter_pid integer,
    p_max_rows bigint DEFAULT 100000,p_max_encoded_bytes bigint DEFAULT 67108864
) RETURNS TABLE (attempt_id bigint,exporter_slot name)
LANGUAGE sql SET search_path=pg_catalog,pg_temp AS $$
    SELECT * FROM lake_replication.admit_native_snapshot_keepers(
        p_subscription,p_generation,p_guard_pid,ARRAY[p_source],p_exporter_pid,p_max_rows,p_max_encoded_bytes)
$$;
REVOKE ALL ON FUNCTION lake_replication.admit_native_snapshot_keeper(bigint,bigint,integer,oid,integer,bigint,bigint) FROM PUBLIC;

-- A new command ends the export transaction even if the walsender and its
-- temporary slot survive. PostgreSQL exposes the transaction's own VXID lock.
CREATE FUNCTION lake_replication.native_snapshot_export_transaction(p_pid integer)
RETURNS text LANGUAGE sql VOLATILE SET search_path=pg_catalog,pg_temp AS $$
    SELECT l.virtualxid FROM pg_locks l
    WHERE l.pid=p_pid AND l.locktype='virtualxid' AND l.virtualxid=l.virtualtransaction
      AND l.mode='ExclusiveLock' AND l.granted
$$;
REVOKE ALL ON FUNCTION lake_replication.native_snapshot_export_transaction(integer) FROM PUBLIC;

CREATE FUNCTION lake_replication.native_snapshot_keeper_failure(
    p_reservation lake_replication.native_snapshot_reservations,
    p_keeper lake_replication.native_snapshot_keepers,
    p_registration lake_replication.native_registration,
    p_lsn pg_lsn
) RETURNS text LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_registration.generation <> p_keeper.generation OR NOT p_registration.running THEN
        RETURN 'generation';
    END IF;
    IF p_registration.database_oid <> p_reservation.database_oid
       OR p_registration.source_tables IS DISTINCT FROM p_reservation.source_tables
       OR p_registration.source_tables IS DISTINCT FROM lake_replication.native_publication_tables(
           p_registration.publication_oid,p_registration.publication) THEN
        RETURN 'source';
    END IF;
    PERFORM pg_stat_clear_snapshot();
    IF NOT EXISTS (
        SELECT FROM lake_replication.native_snapshot_source_guard(p_reservation.guard_pid,
            p_reservation.database_oid,p_registration.worker_oid,p_reservation.source_tables) g
        WHERE (g.backend_started_at,g.virtual_transaction)=
            (p_reservation.guard_started_at,p_reservation.guard_virtual_transaction)
    ) THEN
        RETURN 'guard';
    END IF;
    IF p_lsn IS NULL THEN
        -- Reconciliation can inspect a keeper that died before exporting.
        IF NOT EXISTS (
            SELECT FROM pg_stat_activity a
            WHERE (a.pid,a.backend_start)=(p_reservation.exporter_pid,p_reservation.exporter_started_at)
        ) THEN
            RETURN 'exporter';
        END IF;
    ELSIF NOT lake_replication.native_snapshot_exporter_matches(p_reservation,p_lsn)
       OR p_keeper.exporter_virtual_transaction IS NULL
       OR p_keeper.exporter_virtual_transaction IS DISTINCT FROM
           lake_replication.native_snapshot_export_transaction(p_reservation.exporter_pid) THEN
        RETURN 'exporter';
    END IF;
    IF p_registration.slot_state <> 'ready' OR p_registration.slot_name <> p_keeper.slot_name
       OR NOT EXISTS (
           SELECT FROM pg_replication_slots s
           WHERE s.slot_name=p_keeper.slot_name AND s.datoid=p_reservation.database_oid
             AND s.plugin='pgoutput' AND NOT s.temporary AND NOT s.active AND NOT s.failover AND NOT s.synced
             AND s.invalidation_reason IS NULL
             AND s.wal_status IN ('reserved','extended')
             AND s.restart_lsn<=s.confirmed_flush_lsn
             AND (p_lsn IS NULL OR s.confirmed_flush_lsn<=p_lsn)
       ) THEN
        RETURN 'retained_slot';
    END IF;
    RETURN NULL;
END $$;
REVOKE ALL ON FUNCTION lake_replication.native_snapshot_keeper_failure(
    lake_replication.native_snapshot_reservations,lake_replication.native_snapshot_keepers,
    lake_replication.native_registration,pg_lsn) FROM PUBLIC;

-- Only the trusted controller records the exported name. SQL can verify
-- the slot boundary, and the source reader must still import the actual name.
CREATE FUNCTION lake_replication.check_native_snapshot_keeper(
    p_subscription bigint,p_generation bigint,p_attempt bigint,
    p_snapshot text DEFAULT NULL,p_lsn pg_lsn DEFAULT NULL,p_copier_epoch bigint DEFAULT NULL
) RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    reservation lake_replication.native_snapshot_reservations%ROWTYPE;
    keeper lake_replication.native_snapshot_keepers%ROWTYPE;
    registration lake_replication.native_registration%ROWTYPE;
    failure text;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'native snapshot keeper requires read committed' USING ERRCODE='25001';
    END IF;
    PERFORM lake_replication.assert_native_worker(p_subscription,p_generation);
    SELECT * INTO reservation FROM lake_replication.native_snapshot_reservations
    WHERE subscription_id=p_subscription AND generation=p_generation AND attempt_id=p_attempt FOR UPDATE;
    IF NOT FOUND THEN
        IF p_copier_epoch IS NOT NULL THEN
            RAISE EXCEPTION 'native snapshot copier does not own this attempt attachment' USING ERRCODE='42501';
        END IF;
        RETURN false;
    END IF;
    SELECT * INTO keeper FROM lake_replication.native_snapshot_keepers WHERE attempt_id=p_attempt FOR UPDATE;
    IF p_copier_epoch IS NOT NULL THEN
        -- Validate the caller before recording any loss of keeper health.
        PERFORM pg_stat_clear_snapshot();
        IF keeper.copier_epoch IS DISTINCT FROM p_copier_epoch
           OR NOT EXISTS (
               SELECT FROM pg_stat_activity a
               WHERE (a.pid,a.backend_start)=(keeper.copier_pid,keeper.copier_started_at)
                 AND a.pid=pg_backend_pid() AND a.datid=reservation.database_oid
                 AND a.usesysid=keeper.copier_login AND a.usesysid=session_user::regrole::oid
                 AND a.backend_type='client backend'
           ) THEN
            RAISE EXCEPTION 'native snapshot copier does not own this attempt attachment' USING ERRCODE='42501';
        END IF;
    END IF;
    IF keeper.attempt_id IS NULL OR keeper.invalidation_reason IS NOT NULL OR keeper.activated THEN
        RETURN false;
    END IF;
    IF (p_snapshot IS NULL) <> (p_lsn IS NULL) OR p_snapshot=''
       OR (keeper.consistent_lsn IS NOT NULL AND p_lsn IS NOT NULL AND
           (keeper.snapshot_name,keeper.consistent_lsn) IS DISTINCT FROM (p_snapshot,p_lsn)) THEN
        RAISE EXCEPTION 'native snapshot keeper export boundary changed' USING ERRCODE='55000';
    END IF;
    IF keeper.consistent_lsn IS NULL AND p_lsn IS NULL THEN
        RETURN false;
    END IF;
    IF keeper.consistent_lsn IS NULL THEN
        keeper.exporter_virtual_transaction :=
            lake_replication.native_snapshot_export_transaction(reservation.exporter_pid);
    END IF;
    SELECT * INTO STRICT registration FROM lake_replication.native_registration WHERE subscription_id=p_subscription;
    failure := lake_replication.native_snapshot_keeper_failure(
        reservation,keeper,registration,coalesce(keeper.consistent_lsn,p_lsn));
    -- A caller may have supplied the wrong initial LSN while the exporter
    -- lives. Let it retry recording the boundary observed by the controller.
    IF failure='exporter' AND keeper.consistent_lsn IS NULL THEN
        RETURN false;
    END IF;
    IF failure IS NOT NULL THEN
        UPDATE lake_replication.native_snapshot_keepers SET invalidation_reason=failure WHERE attempt_id=p_attempt;
        RETURN false;
    END IF;
    PERFORM lake_replication.assert_native_keeper_headroom(keeper.slot_name);
    IF keeper.consistent_lsn IS NULL THEN
        UPDATE lake_replication.native_snapshot_keepers SET snapshot_name=p_snapshot,consistent_lsn=p_lsn,
            exporter_virtual_transaction=keeper.exporter_virtual_transaction
        WHERE attempt_id=p_attempt;
    END IF;
    RETURN true;
END $$;
REVOKE ALL ON FUNCTION lake_replication.check_native_snapshot_keeper(bigint,bigint,bigint,text,pg_lsn,bigint) FROM PUBLIC;

-- The controller replaces a claim under the same locks held by a copier
-- transaction. A dead copier leaves its epoch as the next CAS boundary.
CREATE FUNCTION lake_replication.attach_native_snapshot_copier(
    p_subscription bigint,p_generation bigint,p_attempt bigint,p_previous_epoch bigint,
    p_pid integer,p_started_at timestamptz
) RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    keeper lake_replication.native_snapshot_keepers%ROWTYPE;
    registration lake_replication.native_registration%ROWTYPE;
    next_epoch bigint;
BEGIN
    IF NOT lake_replication.check_native_snapshot_keeper(p_subscription,p_generation,p_attempt) THEN
        RETURN NULL;
    END IF;
    SELECT * INTO STRICT keeper FROM lake_replication.native_snapshot_keepers WHERE attempt_id=p_attempt;
    IF keeper.copier_epoch IS DISTINCT FROM p_previous_epoch THEN
        RAISE EXCEPTION 'native snapshot copier attachment epoch changed' USING ERRCODE='55000';
    END IF;
    SELECT * INTO STRICT registration FROM lake_replication.native_registration WHERE subscription_id=p_subscription;
    PERFORM pg_stat_clear_snapshot();
    IF NOT EXISTS (
        SELECT FROM pg_stat_activity a
        JOIN lake_replication.native_snapshot_reservations r ON r.attempt_id=p_attempt
        WHERE (a.pid,a.backend_start)=(p_pid,p_started_at)
          AND a.pid<>pg_backend_pid() AND a.pid<>r.guard_pid
          AND a.datid=registration.database_oid AND a.usesysid=registration.worker_oid
          AND a.backend_type='client backend'
    ) THEN
        RAISE EXCEPTION 'native snapshot copier login or backend does not match' USING ERRCODE='42501';
    END IF;
    UPDATE lake_replication.native_snapshot_keepers k SET copier_epoch=k.copier_epoch+1,
        copier_login=registration.worker_oid,copier_pid=p_pid,copier_started_at=p_started_at
    WHERE k.attempt_id=p_attempt RETURNING k.copier_epoch INTO next_epoch;
    RETURN next_epoch;
END $$;
REVOKE ALL ON FUNCTION lake_replication.attach_native_snapshot_copier(bigint,bigint,bigint,bigint,integer,timestamptz) FROM PUBLIC;

CREATE FUNCTION lake_replication.assert_native_snapshot_copier(
    p_subscription bigint,p_generation bigint,p_attempt bigint,p_epoch bigint
) RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_epoch IS NULL OR p_epoch<=0 THEN
        RAISE EXCEPTION 'native snapshot copier does not own this attempt attachment' USING ERRCODE='42501';
    END IF;
    RETURN lake_replication.check_native_snapshot_keeper(
        p_subscription,p_generation,p_attempt,p_copier_epoch=>p_epoch);
END $$;
REVOKE ALL ON FUNCTION lake_replication.assert_native_snapshot_copier(bigint,bigint,bigint,bigint) FROM PUBLIC;

-- This current control transaction is separate from the reader that imports
-- the snapshot. The keeper and reservation locks also fence copier replacement.
CREATE FUNCTION lake_replication.native_snapshot_copier_progress(
    p_subscription bigint,p_generation bigint,p_attempt bigint,p_epoch bigint,p_source oid
) RETURNS TABLE (
    stage_relation oid,stage_name name,key_column name,next_chunk bigint,
    after_key bigint,complete boolean,snapshot_name text,
    staged_rows bigint,staged_bytes bigint,max_rows bigint,max_encoded_bytes bigint
) LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    progress lake_replication.native_snapshot_copy_progress%ROWTYPE;
    stage_qualified text;
BEGIN
    IF NOT lake_replication.assert_native_snapshot_copier(p_subscription,p_generation,p_attempt,p_epoch) THEN
        RETURN;
    END IF;
    SELECT p.* INTO progress FROM lake_replication.native_snapshot_copy_progress p
    WHERE p.attempt_id=p_attempt AND p.source_relation=p_source FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native snapshot source does not belong to this attempt' USING ERRCODE='55000';
    END IF;
    stage_qualified := format('lake_replication.%I',progress.stage_name);
    EXECUTE format('LOCK TABLE ONLY %s IN ROW EXCLUSIVE MODE',stage_qualified);
    IF to_regclass(stage_qualified)::oid IS DISTINCT FROM progress.stage_relation THEN
        RAISE EXCEPTION 'native snapshot stage identity changed' USING ERRCODE='55000';
    END IF;
    RETURN QUERY SELECT progress.stage_relation,progress.stage_name,progress.key_column,
        progress.next_chunk,progress.after_key,progress.complete,k.snapshot_name,
        progress.staged_rows,progress.staged_bytes,progress.max_rows,progress.max_encoded_bytes
    FROM lake_replication.native_snapshot_keepers k WHERE k.attempt_id=p_attempt;
END $$;
REVOKE ALL ON FUNCTION lake_replication.native_snapshot_copier_progress(bigint,bigint,bigint,bigint,oid) FROM PUBLIC;

CREATE FUNCTION lake_replication.native_snapshot_chunk_receipt(
    p_subscription bigint,p_generation bigint,p_attempt bigint,p_epoch bigint,p_source oid,p_chunk bigint
) RETURNS SETOF lake_replication.native_snapshot_chunk_receipts
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM FROM lake_replication.native_snapshot_copier_progress(
        p_subscription,p_generation,p_attempt,p_epoch,p_source);
    IF NOT FOUND THEN RETURN; END IF;
    RETURN QUERY SELECT r.* FROM lake_replication.native_snapshot_chunk_receipts r
    WHERE r.attempt_id=p_attempt AND r.source_relation=p_source AND r.chunk=p_chunk;
END $$;
REVOKE ALL ON FUNCTION lake_replication.native_snapshot_chunk_receipt(bigint,bigint,bigint,bigint,oid,bigint) FROM PUBLIC;

CREATE FUNCTION lake_replication.stage_native_snapshot_chunk(
    p_subscription bigint,p_generation bigint,p_attempt bigint,p_epoch bigint,p_source oid,
    p_chunk bigint,p_after bigint,p_rows jsonb,p_terminal boolean
) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    progress record;
    stage_qualified text;
    stage_columns text[];
    page_bytes integer;
    page_rows integer;
    last_key bigint;
    valid_keys boolean;
BEGIN
    SELECT * INTO progress FROM lake_replication.native_snapshot_copier_progress(
        p_subscription,p_generation,p_attempt,p_epoch,p_source);
    IF NOT FOUND THEN RETURN false; END IF;
    IF progress.complete OR progress.next_chunk IS DISTINCT FROM p_chunk
       OR progress.after_key IS DISTINCT FROM p_after THEN
        RAISE EXCEPTION 'native snapshot chunk boundary changed' USING ERRCODE='55000';
    END IF;

    IF jsonb_typeof(p_rows) IS DISTINCT FROM 'array' OR p_terminal IS NULL THEN
        RAISE EXCEPTION 'native snapshot chunk requires an array and terminal status' USING ERRCODE='22023';
    END IF;
    page_rows := jsonb_array_length(p_rows);
    page_bytes := octet_length(p_rows::text);
    IF page_rows>1024 OR page_bytes>1048576 OR (page_rows=0 AND NOT p_terminal) THEN
        RAISE EXCEPTION 'native snapshot chunk exceeds its bounds' USING ERRCODE='22023';
    END IF;

    stage_qualified := format('lake_replication.%I',progress.stage_name);
    stage_columns := ARRAY(
        SELECT a.attname::text FROM pg_attribute a
        WHERE a.attrelid=progress.stage_relation AND a.attnum>0 AND NOT a.attisdropped
        ORDER BY a.attname::text COLLATE "C"
    );
    IF EXISTS (SELECT FROM jsonb_array_elements(p_rows) AS r(row)
               WHERE jsonb_typeof(r.row) <> 'object')
       OR EXISTS (SELECT FROM jsonb_array_elements(p_rows) AS r(row)
                  WHERE ARRAY(SELECT k FROM jsonb_object_keys(r.row) AS k ORDER BY k COLLATE "C")
                        IS DISTINCT FROM stage_columns
                     OR jsonb_typeof(r.row->progress.key_column::text) IS DISTINCT FROM 'number') THEN
        RAISE EXCEPTION 'native snapshot chunk does not match the stage descriptor' USING ERRCODE='22023';
    END IF;
    SELECT max(key),coalesce(bool_and(key > coalesce(previous_key,p_after)
        OR coalesce(previous_key,p_after) IS NULL),true)
    INTO last_key,valid_keys
    FROM (
        SELECT key,lag(key) OVER (ORDER BY ordinal) AS previous_key
        FROM jsonb_array_elements(p_rows) WITH ORDINALITY AS r(row,ordinal)
        CROSS JOIN LATERAL (SELECT (r.row->>progress.key_column::text)::bigint AS key) AS k
    ) AS ordered_keys;
    IF NOT valid_keys THEN
        RAISE EXCEPTION 'native snapshot chunk keys must increase beyond its lower bound' USING ERRCODE='22023';
    END IF;

    -- The keeper lock serializes writes across sources. Each page, even
    -- an empty terminal array, consumes the same attempt-wide input budget.
    IF (SELECT sum(staged_rows)+page_rows>min(max_rows)
               OR sum(staged_bytes)+page_bytes>min(max_encoded_bytes)
        FROM lake_replication.native_snapshot_copy_progress WHERE attempt_id=p_attempt) THEN
        RAISE EXCEPTION 'native snapshot staging budget exhausted' USING ERRCODE='53000';
    END IF;
    -- Reserve database capacity before inserting the heap rows. Any later
    -- conversion or receipt failure rolls back progress and the charge.
    UPDATE lake_replication.native_snapshot_copy_progress SET next_chunk=p_chunk+1,
        staged_rows=staged_rows+page_rows,staged_bytes=staged_bytes+page_bytes,
        after_key=coalesce(last_key,p_after),complete=p_terminal
    WHERE attempt_id=p_attempt AND source_relation=p_source;
    EXECUTE format('INSERT INTO %1$s SELECT * FROM jsonb_populate_recordset(NULL::%1$s,$1)',
        stage_qualified) USING p_rows;
    INSERT INTO lake_replication.native_snapshot_chunk_receipts
        (attempt_id,source_relation,chunk,after_key,last_key,row_count,encoded_bytes,terminal,copier_epoch)
    VALUES (p_attempt,p_source,p_chunk,p_after,last_key,page_rows,page_bytes,p_terminal,p_epoch);
    RETURN true;
END $$;
REVOKE ALL ON FUNCTION lake_replication.stage_native_snapshot_chunk(
    bigint,bigint,bigint,bigint,oid,bigint,bigint,jsonb,boolean) FROM PUBLIC;

-- Verification uses the keeper's current fences, independent of the copier
-- attachment. A separate trusted reader must import snapshot_name before
-- reading any source rows and acquire the requested page in primary-key order.
CREATE FUNCTION lake_replication.native_snapshot_verifier_progress(
    p_subscription bigint,p_generation bigint,p_attempt bigint,p_source oid
) RETURNS TABLE (
    stage_relation oid,stage_name name,key_column name,snapshot_name text,consistent_lsn pg_lsn,
    next_chunk bigint,after_key bigint,row_count integer,terminal boolean,verified boolean
) LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    progress lake_replication.native_snapshot_copy_progress%ROWTYPE;
    keeper lake_replication.native_snapshot_keepers%ROWTYPE;
    receipt lake_replication.native_snapshot_chunk_receipts%ROWTYPE;
    stage_qualified text;
    stage_node oid;
BEGIN
    IF NOT lake_replication.check_native_snapshot_keeper(p_subscription,p_generation,p_attempt) THEN
        RETURN;
    END IF;
    SELECT * INTO progress FROM lake_replication.native_snapshot_copy_progress p
    WHERE p.attempt_id=p_attempt AND p.source_relation=p_source FOR UPDATE;
    IF NOT FOUND OR NOT progress.complete OR progress.next_chunk=0 THEN
        RAISE EXCEPTION 'native snapshot staging is incomplete' USING ERRCODE='55000';
    END IF;
    SELECT * INTO STRICT keeper FROM lake_replication.native_snapshot_keepers k WHERE k.attempt_id=p_attempt;

    stage_qualified := format('lake_replication.%I',progress.stage_name);
    IF to_regclass(stage_qualified)::oid IS DISTINCT FROM progress.stage_relation THEN
        RAISE EXCEPTION 'native snapshot stage identity changed' USING ERRCODE='55000';
    END IF;
    EXECUTE format('LOCK TABLE ONLY %s IN SHARE MODE',stage_qualified);
    stage_node := pg_relation_filenode(stage_qualified::regclass);
    IF to_regclass(stage_qualified)::oid IS DISTINCT FROM progress.stage_relation
       OR stage_node IS NULL
       OR (progress.verification_stage_node IS NOT NULL AND stage_node<>progress.verification_stage_node)
       OR NOT EXISTS (SELECT FROM pg_trigger
                      WHERE tgrelid=progress.stage_relation AND tgname='native_snapshot_sealed_stage'
                        AND tgenabled='A'
                        AND tgfoid='lake_replication.guard_native_snapshot_stage()'::regprocedure) THEN
        RAISE EXCEPTION 'native snapshot stage identity changed' USING ERRCODE='55000';
    END IF;
    IF progress.verification_stage_node IS NULL THEN
        UPDATE lake_replication.native_snapshot_copy_progress p SET verification_stage_node=stage_node
        WHERE p.attempt_id=p_attempt AND p.source_relation=p_source;
    END IF;
    IF NOT progress.verified THEN
        SELECT * INTO receipt FROM lake_replication.native_snapshot_chunk_receipts r
        WHERE r.attempt_id=p_attempt AND r.source_relation=p_source AND r.chunk=progress.verified_next_chunk;
        IF NOT FOUND OR receipt.after_key IS DISTINCT FROM progress.verified_after_key
           OR receipt.terminal IS DISTINCT FROM (receipt.chunk=progress.next_chunk-1)
           OR receipt.copier_epoch NOT BETWEEN progress.verified_copier_epoch AND keeper.copier_epoch THEN
            RAISE EXCEPTION 'native snapshot receipt chain differs from verification boundary' USING ERRCODE='55000';
        END IF;
    END IF;
    RETURN QUERY SELECT progress.stage_relation,progress.stage_name,progress.key_column,
        keeper.snapshot_name,keeper.consistent_lsn,progress.verified_next_chunk,progress.verified_after_key,
        receipt.row_count,receipt.terminal,progress.verified;
END $$;
REVOKE ALL ON FUNCTION lake_replication.native_snapshot_verifier_progress(bigint,bigint,bigint,oid) FROM PUBLIC;

CREATE FUNCTION lake_replication.verify_native_snapshot_chunk(
    p_subscription bigint,p_generation bigint,p_attempt bigint,p_source oid,p_chunk bigint,p_after bigint,p_rows jsonb
) RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    boundary record;
    progress lake_replication.native_snapshot_copy_progress%ROWTYPE;
    receipt lake_replication.native_snapshot_chunk_receipts%ROWTYPE;
    staged_row jsonb;
    page_rows integer;
    matched_rows integer := 0;
    last_key bigint;
    page_bytes integer;
BEGIN
    SELECT * INTO boundary FROM lake_replication.native_snapshot_verifier_progress(
        p_subscription,p_generation,p_attempt,p_source);
    IF NOT FOUND THEN RETURN false; END IF;
    IF boundary.verified OR boundary.next_chunk IS DISTINCT FROM p_chunk
       OR boundary.after_key IS DISTINCT FROM p_after THEN
        RAISE EXCEPTION 'native snapshot verification boundary changed' USING ERRCODE='55000';
    END IF;
    IF jsonb_typeof(p_rows) IS DISTINCT FROM 'array' THEN
        RAISE EXCEPTION 'native snapshot verification requires an array' USING ERRCODE='22023';
    END IF;
    page_rows := jsonb_array_length(p_rows);
    page_bytes := octet_length(p_rows::text);
    IF page_rows>1024 OR page_bytes>1048576 THEN
        RAISE EXCEPTION 'native snapshot verification page exceeds its bounds' USING ERRCODE='22023';
    END IF;

    -- A terminal page also tests exhaustion. The source reader must check
    -- the same lookahead against the original snapshot before sending it.
    FOR staged_row IN EXECUTE format(
        'SELECT to_jsonb(s.*) FROM ONLY %s s %s ORDER BY s.%I LIMIT $2',
        format('lake_replication.%I',boundary.stage_name),
        CASE WHEN p_after IS NULL THEN '' ELSE format('WHERE s.%I>$1',boundary.key_column) END,
        boundary.key_column)
        USING p_after,boundary.row_count+boundary.terminal::integer
    LOOP
        IF matched_rows>=boundary.row_count
           OR staged_row::text COLLATE "C" IS DISTINCT FROM (p_rows->matched_rows)::text COLLATE "C" THEN
            RAISE EXCEPTION 'native snapshot stage differs from exported snapshot' USING ERRCODE='55000';
        END IF;
        last_key := (staged_row->>boundary.key_column::text)::bigint;
        matched_rows := matched_rows+1;
    END LOOP;
    IF matched_rows<>boundary.row_count OR matched_rows<>page_rows THEN
        RAISE EXCEPTION 'native snapshot stage differs from exported snapshot' USING ERRCODE='55000';
    END IF;

    SELECT * INTO STRICT progress FROM lake_replication.native_snapshot_copy_progress p
    WHERE p.attempt_id=p_attempt AND p.source_relation=p_source;
    SELECT * INTO STRICT receipt FROM lake_replication.native_snapshot_chunk_receipts r
    WHERE r.attempt_id=p_attempt AND r.source_relation=p_source AND r.chunk=p_chunk;
    IF (receipt.last_key,receipt.encoded_bytes) IS DISTINCT FROM (last_key,page_bytes)
       OR matched_rows>progress.staged_rows-progress.verified_rows
       OR page_bytes>progress.staged_bytes-progress.verified_bytes
       OR (boundary.terminal AND (
           coalesce(last_key,p_after) IS DISTINCT FROM progress.after_key
           OR matched_rows<>progress.staged_rows-progress.verified_rows
           OR page_bytes<>progress.staged_bytes-progress.verified_bytes
           OR EXISTS (SELECT FROM lake_replication.native_snapshot_chunk_receipts r
                      WHERE r.attempt_id=p_attempt AND r.source_relation=p_source
                        AND r.chunk>=progress.next_chunk))) THEN
        RAISE EXCEPTION 'native snapshot receipt chain differs from verified pages' USING ERRCODE='55000';
    END IF;
    UPDATE lake_replication.native_snapshot_copy_progress p SET verified_next_chunk=p_chunk+1,
        verified_after_key=coalesce(last_key,p_after),verified_rows=p.verified_rows+matched_rows,
        verified_bytes=p.verified_bytes+page_bytes,verified_copier_epoch=receipt.copier_epoch
    WHERE p.attempt_id=p_attempt AND p.source_relation=p_source;
    RETURN true;
END $$;
REVOKE ALL ON FUNCTION lake_replication.verify_native_snapshot_chunk(
    bigint,bigint,bigint,oid,bigint,bigint,jsonb) FROM PUBLIC;

-- The sealed heap has a unique integer key. Check every target row via
-- that index and sort only the keys for duplicate detection. A presorted
-- aggregate could otherwise carry the entire wide target through a sort.
CREATE FUNCTION lake_replication.native_snapshot_rows_match(
    p_stage regclass,p_target regclass,p_key name
) RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET enable_presorted_aggregate=off AS $$
DECLARE
    matches boolean;
BEGIN
    EXECUTE format($compare$
        SELECT count(*) = (SELECT count(*) FROM ONLY %1$s)
           AND count(*) = count(DISTINCT t.%3$I)
           AND coalesce(bool_and(to_jsonb(t.*)::text COLLATE "C" IS NOT DISTINCT FROM
               (SELECT to_jsonb(s.*)::text COLLATE "C" FROM ONLY %1$s s WHERE s.%3$I=t.%3$I)),true)
        FROM %2$s t
    $compare$,p_stage,p_target,p_key) INTO STRICT matches;
    RETURN matches;
END $$;
REVOKE ALL ON FUNCTION lake_replication.native_snapshot_rows_match(regclass,regclass,name) FROM PUBLIC;

-- The controller must have prepared the subscription's native control schema.
-- The verified heap is the only row input for this bounded activation.
CREATE FUNCTION lake_replication.activate_native_snapshot(
    p_subscription bigint,p_generation bigint,p_attempt bigint,p_source oid
) RETURNS oid LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    registration lake_replication.native_registration%ROWTYPE;
    keeper lake_replication.native_snapshot_keepers%ROWTYPE;
    progress lake_replication.native_snapshot_copy_progress%ROWTYPE;
    scope name := 'lake_direct_' || p_subscription;
    source_oid oid;
    progress_sources oid[];
    total_rows numeric;
    total_bytes numeric;
    verified boolean;
    stage_qualified text;
    target_qualified text;
    columns_sql text;
    column_names text;
    destination oid;
    destinations oid[] := '{}';
    copied bigint;
    exact_rows boolean;
    initialized boolean;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' OR pg_is_in_recovery()
       OR current_setting('synchronous_commit') <> 'on' THEN
        RAISE EXCEPTION 'native snapshot activation requires read committed on the primary with synchronous commit'
            USING ERRCODE='25001';
    END IF;
    PERFORM lake_replication.assert_native_worker(p_subscription,p_generation);
    -- Take the exclusive registration fence before locking the reservation.
    -- Do not wait behind another session that holds the shared worker fence.
    SELECT * INTO STRICT registration FROM lake_replication.native_registration
    WHERE subscription_id=p_subscription FOR UPDATE NOWAIT;
    IF p_source IS DISTINCT FROM registration.source_tables[1] THEN
        RAISE EXCEPTION 'native snapshot activation requires the first registered source' USING ERRCODE='55000';
    END IF;
    IF EXISTS (SELECT FROM lake_replication.native_snapshot_activations WHERE subscription_id=p_subscription) THEN
        RAISE EXCEPTION 'native snapshot already has an activation receipt' USING ERRCODE='55000';
    END IF;
    IF NOT lake_replication.check_native_snapshot_keeper(p_subscription,p_generation,p_attempt) THEN
        RETURN NULL;
    END IF;
    SELECT * INTO STRICT keeper FROM lake_replication.native_snapshot_keepers WHERE attempt_id=p_attempt;
    SELECT array_agg(p.source_relation ORDER BY p.source_relation),sum(p.verified_rows),sum(p.verified_bytes)
    INTO progress_sources,total_rows,total_bytes
    FROM lake_replication.native_snapshot_copy_progress p WHERE p.attempt_id=p_attempt;
    IF progress_sources IS DISTINCT FROM registration.source_tables THEN
        RAISE EXCEPTION 'native snapshot copy progress differs from the registered sources' USING ERRCODE='55000';
    END IF;
    IF total_rows>250000 OR total_bytes>134217728 OR EXISTS (
        SELECT FROM lake_replication.native_snapshot_copy_progress p
        WHERE p.attempt_id=p_attempt AND (total_rows>p.max_rows OR total_bytes>p.max_encoded_bytes)
    ) THEN
        RAISE EXCEPTION 'native snapshot exceeds the Iceberg activation input budget' USING ERRCODE='53000';
    END IF;

    -- Validate and hold every sealed stage before writing any mirror data.
    FOREACH source_oid IN ARRAY registration.source_tables LOOP
        SELECT v.verified INTO verified FROM lake_replication.native_snapshot_verifier_progress(
            p_subscription,p_generation,p_attempt,source_oid) v;
        IF NOT FOUND THEN RETURN NULL; END IF;
        IF verified IS NOT TRUE THEN
            RAISE EXCEPTION 'native snapshot coverage must be verified before activation' USING ERRCODE='55000';
        END IF;
    END LOOP;

    IF EXISTS (
        SELECT FROM lake_replication.native_snapshot_copy_progress p
        LEFT JOIN LATERAL lake_replication.native_snapshot_source_definition(p.source_relation) d ON true
        WHERE p.attempt_id=p_attempt AND d.definition IS DISTINCT FROM p.source_definition
    ) THEN
        RAISE EXCEPTION 'native snapshot source definition changed' USING ERRCODE='55000';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_namespace n WHERE n.oid=registration.control_namespace
                   AND n.nspname=scope AND n.nspowner=current_user::regrole::oid)
       OR EXISTS (SELECT FROM lake_replication.native_target_identity WHERE subscription_id=p_subscription) THEN
        RAISE EXCEPTION 'native snapshot control schema or target ownership is invalid' USING ERRCODE='55000';
    END IF;
    EXECUTE format('SELECT EXISTS (SELECT FROM ONLY %1$I.stream)
                        OR EXISTS (SELECT FROM ONLY %1$I.mapping)
                        OR EXISTS (SELECT FROM ONLY %1$I.snapshot_state)
                        OR EXISTS (SELECT FROM ONLY %1$I.snapshot_tables)',scope) INTO initialized;
    IF initialized THEN
        RAISE EXCEPTION 'native snapshot control already contains activation state' USING ERRCODE='55000';
    END IF;
    PERFORM lake_replication.lock_target_claim(registration.target_schema);
    IF registration.target_namespace IS NULL OR registration.target_namespace IS DISTINCT FROM
        to_regnamespace(registration.target_schema::text)::oid THEN
        RAISE EXCEPTION 'native snapshot requires its reserved target namespace' USING ERRCODE='55000';
    END IF;
    IF EXISTS (
        SELECT FROM lake_replication.native_snapshot_copy_progress p WHERE p.attempt_id=p_attempt
          AND to_regclass(format('%I.%I',registration.target_schema,p.source_definition->>1)) IS NOT NULL
    ) THEN
        RAISE EXCEPTION 'native snapshot destination already exists' USING ERRCODE='55000';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_extension WHERE extname='pg_lake_table') THEN
        RAISE EXCEPTION 'native snapshot activation requires pg_lake_table' USING ERRCODE='0A000';
    END IF;
    FOR progress IN
        SELECT p.* FROM lake_replication.native_snapshot_copy_progress p
        WHERE p.attempt_id=p_attempt ORDER BY p.source_relation
    LOOP
        stage_qualified := format('lake_replication.%I',progress.stage_name);
        target_qualified := format('%I.%I',registration.target_schema,progress.source_definition->>1);
        SELECT string_agg(format('%I %s%s',a.attname,format_type(a.atttypid,a.atttypmod),
                      CASE WHEN a.attnotnull THEN ' NOT NULL' ELSE '' END),',' ORDER BY a.attnum),
               string_agg(format('%I',a.attname),',' ORDER BY a.attnum)
        INTO columns_sql,column_names
        FROM pg_attribute a WHERE a.attrelid=progress.source_relation AND a.attnum>0 AND NOT a.attisdropped;
        EXECUTE format('CREATE TABLE %s (%s) USING iceberg WITH (catalog=''postgres'')',target_qualified,columns_sql);
        destination := to_regclass(target_qualified)::oid;
        IF lake_replication.lock_insert_group_targets(ARRAY[destination::regclass]) IS NOT TRUE THEN
            RAISE EXCEPTION 'native snapshot target is outside the local Iceberg contract' USING ERRCODE='55000';
        END IF;
        EXECUTE format('INSERT INTO %s (%s) SELECT %s FROM ONLY %s',
            target_qualified,column_names,column_names,stage_qualified);
        GET DIAGNOSTICS copied=ROW_COUNT;
        exact_rows := lake_replication.native_snapshot_rows_match(
            progress.stage_relation::regclass,destination::regclass,progress.key_column);
        IF copied<>progress.verified_rows OR exact_rows IS NOT TRUE THEN
            RAISE EXCEPTION 'native Iceberg snapshot differs from its verified stage' USING ERRCODE='55000';
        END IF;
        destinations := array_append(destinations,destination);
        EXECUTE format('INSERT INTO %1$I.mapping VALUES ($1::regclass,$2::regclass,
            %1$I.descriptor($1::regclass),%1$I.shape($1::regclass),%1$I.shape($2::regclass))',scope)
        USING progress.source_relation,destination;
        EXECUTE format('INSERT INTO %I.snapshot_tables (source_relation,rows_copied,input_bytes) VALUES ($1,$2,$3)',scope)
        USING progress.source_relation,copied,progress.verified_bytes;
    END LOOP;
    PERFORM lake_replication.bind_native_targets(p_subscription,destinations);
    EXECUTE format('INSERT INTO %I.snapshot_state (id,snapshot_name,consistent_lsn,rows_copied,input_bytes,table_count)
                    VALUES (1,$1,$2,$3,$4,$5)',scope)
    USING keeper.snapshot_name,keeper.consistent_lsn,total_rows,total_bytes,cardinality(destinations);
    EXECUTE format('INSERT INTO %I.stream
        (id,slot_name,publication,system_identifier,database_oid,timeline,published_lsn,replay_lsn)
        VALUES (1,$1,$2,$3,$4,$5,$6,$6)',scope)
    USING registration.slot_name,registration.publication,registration.system_identifier::text,
        registration.database_oid,registration.timeline,keeper.consistent_lsn;
    -- Publish the complete set of per-source receipts only after both
    -- the aggregate checkpoint and all target claims have been written.
    INSERT INTO lake_replication.native_snapshot_activations
    SELECT p_attempt,p_subscription,p_generation,registration.system_identifier,registration.database_oid,
           registration.timeline,registration.slot_name,p.source_relation,registration.target_namespace,
           destinations[array_position(registration.source_tables,p.source_relation)],
           keeper.consistent_lsn,keeper.consistent_lsn,p.verified_rows,p.verified_bytes
    FROM lake_replication.native_snapshot_copy_progress p
    WHERE p.attempt_id=p_attempt ORDER BY p.source_relation;
    IF NOT lake_replication.check_native_snapshot_keeper(p_subscription,p_generation,p_attempt) THEN
        RAISE EXCEPTION 'native snapshot lost its keeper during activation' USING ERRCODE='55000';
    END IF;
    IF EXISTS (
        SELECT FROM lake_replication.native_snapshot_copy_progress p
        LEFT JOIN LATERAL lake_replication.native_snapshot_source_definition(p.source_relation) d ON true
        WHERE p.attempt_id=p_attempt AND d.definition IS DISTINCT FROM p.source_definition
    ) THEN
        RAISE EXCEPTION 'native snapshot source definition changed during activation' USING ERRCODE='55000';
    END IF;
    UPDATE lake_replication.native_snapshot_keepers SET activated=true WHERE attempt_id=p_attempt;
    RETURN destinations[1];
END $$;
REVOKE ALL ON FUNCTION lake_replication.activate_native_snapshot(bigint,bigint,bigint,oid) FROM PUBLIC;

-- Privileged controller reconciliation can observe an obsolete generation.
-- A charged attempt may be released only after both keeper connections exit.
CREATE FUNCTION lake_replication.reconcile_native_snapshot_keeper(p_subscription bigint,p_attempt bigint)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    reservation lake_replication.native_snapshot_reservations%ROWTYPE;
    keeper lake_replication.native_snapshot_keepers%ROWTYPE;
    registration lake_replication.native_registration%ROWTYPE;
    failure text;
    progress lake_replication.native_snapshot_copy_progress%ROWTYPE;
    stage_qualified text;
    expected_name text;
    source_oid oid;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' OR pg_is_in_recovery() THEN
        RAISE EXCEPTION 'native snapshot keeper reconciliation requires a current primary transaction' USING ERRCODE='25001';
    END IF;
    SELECT * INTO registration FROM lake_replication.native_registration
    WHERE subscription_id=p_subscription FOR SHARE NOWAIT;
    IF NOT FOUND THEN
        RETURN false;
    END IF;
    PERFORM FROM lake_replication.native_snapshot_limits WHERE id FOR UPDATE NOWAIT;
    SELECT * INTO reservation FROM lake_replication.native_snapshot_reservations
    WHERE subscription_id=p_subscription AND attempt_id=p_attempt FOR UPDATE NOWAIT;
    IF NOT FOUND THEN
        SELECT * INTO keeper FROM lake_replication.native_snapshot_keepers
        WHERE subscription_id=p_subscription AND attempt_id=p_attempt;
        IF NOT FOUND THEN RETURN false; END IF;
        IF keeper.released_at IS NULL THEN
            RAISE EXCEPTION 'unreleased native snapshot keeper has no reservation' USING ERRCODE='55000';
        END IF;
        RETURN true;
    END IF;
    SELECT * INTO keeper FROM lake_replication.native_snapshot_keepers WHERE attempt_id=p_attempt FOR UPDATE NOWAIT;
    IF NOT FOUND THEN
        RETURN false;
    END IF;
    IF keeper.subscription_id<>p_subscription OR keeper.generation<>reservation.generation
       OR keeper.released_at IS NOT NULL
       OR ARRAY(SELECT a.source_relation FROM lake_replication.native_snapshot_activations a
                WHERE a.attempt_id=p_attempt AND a.subscription_id=p_subscription
                  AND a.generation=keeper.generation ORDER BY a.source_relation)
          IS DISTINCT FROM (CASE WHEN keeper.activated THEN reservation.source_tables ELSE ARRAY[]::oid[] END)
       OR EXISTS (SELECT FROM lake_replication.native_snapshot_activations a
                  WHERE a.attempt_id=p_attempt AND (a.subscription_id<>p_subscription OR a.generation<>keeper.generation)) THEN
        RAISE EXCEPTION 'native snapshot keeper cleanup identity mismatch' USING ERRCODE='55000';
    END IF;
    IF NOT keeper.activated THEN
        failure := coalesce(keeper.invalidation_reason,lake_replication.native_snapshot_keeper_failure(
            reservation,keeper,registration,keeper.consistent_lsn));
        IF failure IS NULL THEN
            RETURN false;
        END IF;
    END IF;
    PERFORM pg_stat_clear_snapshot();
    IF EXISTS (
        SELECT FROM pg_stat_activity a WHERE (a.pid,a.backend_start) IN (
            (reservation.guard_pid,reservation.guard_started_at),
            (reservation.exporter_pid,reservation.exporter_started_at))
    ) THEN
        IF failure IS NOT NULL AND keeper.invalidation_reason IS NULL THEN
            UPDATE lake_replication.native_snapshot_keepers SET invalidation_reason=failure WHERE attempt_id=p_attempt;
        END IF;
        RETURN false;
    END IF;
    -- Recompute each name from the reservation. All drops and release
    -- share a transaction, so a later busy or missing stage rolls back all.
    FOREACH source_oid IN ARRAY reservation.source_tables LOOP
        SELECT * INTO STRICT progress FROM lake_replication.native_snapshot_copy_progress
        WHERE attempt_id=p_attempt AND source_relation=source_oid FOR UPDATE NOWAIT;
        expected_name := 'native_snapshot_stage_' || p_attempt ||
            CASE WHEN cardinality(reservation.source_tables)>1 THEN '_' || source_oid ELSE '' END;
        stage_qualified := format('lake_replication.%I',expected_name);
        IF progress.stage_name::text<>expected_name
           OR to_regclass(stage_qualified)::oid IS DISTINCT FROM progress.stage_relation THEN
            RAISE EXCEPTION 'native snapshot stage identity changed' USING ERRCODE='55000';
        END IF;
        EXECUTE format('LOCK TABLE ONLY %s IN ACCESS EXCLUSIVE MODE NOWAIT',stage_qualified);
        IF to_regclass(stage_qualified)::oid IS DISTINCT FROM progress.stage_relation
           OR NOT EXISTS (
               SELECT FROM pg_class c JOIN pg_trigger t ON t.tgrelid=c.oid
               WHERE c.oid=progress.stage_relation AND c.relowner=current_user::regrole::oid
                 AND c.relkind='r' AND c.relpersistence='p' AND NOT c.relispartition
                 AND t.tgname='native_snapshot_sealed_stage' AND t.tgenabled='A'
                 AND t.tgfoid='lake_replication.guard_native_snapshot_stage()'::regprocedure
           ) THEN
            RAISE EXCEPTION 'native snapshot cleanup requires the original private heap' USING ERRCODE='55000';
        END IF;
        EXECUTE format('DROP TABLE %s',stage_qualified);
    END LOOP;
    IF EXISTS (SELECT FROM lake_replication.native_snapshot_copy_progress
               WHERE attempt_id=p_attempt AND source_relation<>ALL(reservation.source_tables)) THEN
        RAISE EXCEPTION 'native snapshot has unexpected stages' USING ERRCODE='55000';
    END IF;
    DELETE FROM lake_replication.native_snapshot_copy_progress WHERE attempt_id=p_attempt;
    DELETE FROM lake_replication.native_snapshot_reservations WHERE attempt_id=p_attempt;
    UPDATE lake_replication.native_snapshot_keepers SET invalidation_reason=failure,released_at=clock_timestamp()
    WHERE attempt_id=p_attempt;
    RETURN true;
END $$;
REVOKE ALL ON FUNCTION lake_replication.reconcile_native_snapshot_keeper(bigint,bigint) FROM PUBLIC;

-- The controller calls this in a fresh transaction after keeper cleanup and
-- before releasing the CDC dispatch fence. No replay or repair is performed.
CREATE FUNCTION lake_replication.check_native_snapshot_dispatch(
    p_subscription bigint,p_generation bigint,p_attempt bigint,p_source oid,p_managed boolean
) RETURNS oid LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    registration lake_replication.native_registration%ROWTYPE;
    launch lake_replication.worker_launch_config%ROWTYPE;
    keeper lake_replication.native_snapshot_keepers%ROWTYPE;
    scope name := 'lake_direct_' || p_subscription;
    source_oid oid;
    receipt_sources oid[];
    receipt_targets oid[];
    total_rows numeric;
    total_bytes numeric;
    receipt_matches boolean;
    control_matches boolean;
    live_floor pg_lsn;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' OR pg_is_in_recovery() THEN
        RAISE EXCEPTION 'native snapshot recovery requires read committed on the primary' USING ERRCODE='25001';
    END IF;
    PERFORM FROM lake_replication.service_status
    WHERE subscription_id=p_subscription AND desired_state='running' FOR SHARE NOWAIT;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native snapshot recovery requires a running service' USING ERRCODE='55000';
    END IF;
    SELECT * INTO launch FROM lake_replication.worker_launch_config
    WHERE subscription_id=p_subscription AND config_generation=p_generation
      AND publication_mode='native' AND desired_state='running' AND native_failure IS NULL
      AND source_database=current_database() AND destination_database=current_database()
      AND source_address=destination_address
    FOR SHARE NOWAIT;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native snapshot recovery requires the current native launch' USING ERRCODE='55000';
    END IF;
    PERFORM FROM lake_replication.native_publication_fence WHERE id FOR SHARE NOWAIT;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native snapshot recovery cannot pin the publication' USING ERRCODE='55000';
    END IF;
    SELECT n.* INTO registration
    FROM lake_replication.native_registration n
    JOIN lake_replication.subscriptions s USING (subscription_id)
    JOIN lake_replication.sources src USING (source_id)
    WHERE n.subscription_id=p_subscription AND n.generation=p_generation AND n.running
      AND n.slot_state='ready' AND n.source_tables[1]=p_source
      AND n.source_tables=lake_replication.native_publication_tables(n.publication_oid,n.publication)
      AND launch.slot_name=n.slot_name::text AND launch.publication_name=n.publication::text
      AND launch.destination_schema=n.target_schema::text
      AND s.slot_name=n.slot_name AND s.publication_names=ARRAY[n.publication::text]
      AND (src.system_identifier,src.database_oid,src.timeline)=(n.system_identifier,n.database_oid,n.timeline)
      AND n.system_identifier=(pg_control_system()).system_identifier::numeric
      AND n.database_oid=(SELECT oid FROM pg_database WHERE datname=current_database())
      AND n.timeline=(pg_control_checkpoint()).timeline_id
    FOR SHARE OF s,src NOWAIT FOR UPDATE OF n NOWAIT;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native snapshot recovery registration does not match' USING ERRCODE='55000';
    END IF;

    -- Keep source DML possible while fencing replacement and schema changes
    -- through the dispatch decision. Revalidate the locked relation by OID.
    FOREACH source_oid IN ARRAY registration.source_tables LOOP
        EXECUTE format('LOCK TABLE ONLY %s IN ACCESS SHARE MODE NOWAIT',source_oid::regclass);
        IF NOT EXISTS (SELECT FROM pg_locks WHERE pid=pg_backend_pid() AND locktype='relation'
                       AND database=registration.database_oid AND relation=source_oid AND granted
                       AND mode='AccessShareLock') THEN
            RAISE EXCEPTION 'native snapshot recovery could not pin the original source' USING ERRCODE='55000';
        END IF;
    END LOOP;
    SELECT * INTO keeper FROM lake_replication.native_snapshot_keepers
    WHERE attempt_id=p_attempt AND subscription_id=p_subscription
      AND (generation=p_generation OR (p_managed AND generation<p_generation))
      AND slot_name=registration.slot_name AND activated AND released_at IS NOT NULL
      AND invalidation_reason IS NULL;
    IF NOT FOUND OR EXISTS (
        SELECT FROM lake_replication.native_snapshot_reservations WHERE subscription_id=p_subscription
    ) OR EXISTS (
        SELECT FROM lake_replication.native_snapshot_copy_progress WHERE attempt_id=p_attempt
    ) THEN
        RAISE EXCEPTION 'native snapshot recovery requires a released activated keeper' USING ERRCODE='55000';
    END IF;
    SELECT array_agg(a.source_relation ORDER BY a.source_relation),
           array_agg(a.target_relation ORDER BY a.source_relation),
           sum(a.copied_rows),sum(a.copied_bytes),
           bool_and(((a.attempt_id,a.subscription_id,a.generation)=(p_attempt,p_subscription,keeper.generation)
             AND (a.system_identifier,a.database_oid,a.timeline,a.slot_name,a.target_namespace)=
                 (registration.system_identifier,registration.database_oid,registration.timeline,
                  registration.slot_name,registration.target_namespace)
             AND a.published_lsn=keeper.consistent_lsn AND a.replay_lsn=keeper.consistent_lsn
             AND a.replay_lsn>'0/0'::pg_lsn AND a.copied_rows>=0 AND a.copied_bytes>=2) IS TRUE)
    INTO receipt_sources,receipt_targets,total_rows,total_bytes,receipt_matches
    FROM lake_replication.native_snapshot_activations a
    WHERE a.attempt_id=p_attempt OR a.subscription_id=p_subscription;
    IF receipt_matches IS NOT TRUE OR receipt_sources IS DISTINCT FROM registration.source_tables
       OR total_rows>250000 OR total_bytes>134217728 THEN
        RAISE EXCEPTION 'native snapshot recovery receipt does not match' USING ERRCODE='55000';
    END IF;

    IF ARRAY(SELECT i.target_oid FROM lake_replication.native_target_identity i
             WHERE i.subscription_id=p_subscription ORDER BY i.target_oid)
       IS DISTINCT FROM ARRAY(SELECT t FROM unnest(receipt_targets) t ORDER BY t) THEN
        RAISE EXCEPTION 'native snapshot recovery mirror claim does not match' USING ERRCODE='55000';
    END IF;
    IF lake_replication.lock_insert_group_targets(receipt_targets::regclass[]) IS NOT TRUE THEN
        RAISE EXCEPTION 'native snapshot recovery requires a local Iceberg mirror' USING ERRCODE='55000';
    END IF;
    IF EXISTS (
        SELECT FROM lake_replication.native_snapshot_activations a
        WHERE a.attempt_id=p_attempt AND NOT EXISTS (
            SELECT FROM pg_class dst
            JOIN pg_namespace ns ON ns.oid=dst.relnamespace
            JOIN pg_class src ON src.oid=a.source_relation AND src.relname=dst.relname
            WHERE dst.oid=a.target_relation AND dst.relkind='f'
              AND ns.oid=a.target_namespace AND ns.nspname=registration.target_schema
        )
    ) THEN
        RAISE EXCEPTION 'native snapshot recovery mirror binding does not match' USING ERRCODE='55000';
    END IF;
    IF NOT EXISTS (
        SELECT FROM pg_namespace n WHERE n.oid=registration.control_namespace
          AND n.nspname=scope AND n.nspowner=current_user::regrole::oid
          AND (SELECT count(*) FROM pg_class c WHERE c.relnamespace=n.oid
               AND c.relowner=n.nspowner AND c.relkind='r'
               AND c.relname IN ('stream','mapping','snapshot_state','snapshot_tables'))=4
    ) THEN
        RAISE EXCEPTION 'native snapshot recovery control identity does not match' USING ERRCODE='55000';
    END IF;
    EXECUTE format($check$
        SELECT
            (SELECT count(*)=1 AND bool_and(s.id=1 AND s.slot_name=($1).slot_name
                AND s.publication=($1).publication AND s.system_identifier=($1).system_identifier::text
                AND s.database_oid=($1).database_oid AND s.timeline=($1).timeline
                AND ((s.published_lsn=($2).consistent_lsn AND s.replay_lsn=($2).consistent_lsn
                      AND s.commits=0 AND s.publications=0 AND s.last_digest IS NULL)
                  OR ($3 AND ($2).dispatch_verified_at IS NOT NULL
                      AND s.published_lsn>($2).consistent_lsn AND s.replay_lsn=s.published_lsn
                      AND s.commits>=s.publications AND s.publications>0 AND s.last_digest IS NOT NULL)))
             FROM ONLY %1$I.stream s)
        AND (SELECT array_agg(m.source_relation::oid ORDER BY m.source_relation::oid)=($1).source_tables
                AND bool_and((m.destination_relation::oid=a.target_relation
                    AND m.descriptor=%1$I.descriptor(m.source_relation)
                    AND m.source_shape=%1$I.shape(m.source_relation)
                    AND m.destination_shape=%1$I.shape(m.destination_relation)) IS TRUE)
             FROM ONLY %1$I.mapping m
             LEFT JOIN lake_replication.native_snapshot_activations a
               ON a.attempt_id=($2).attempt_id AND a.source_relation=m.source_relation::oid)
        AND (SELECT count(*)=1 AND bool_and(a.id=1 AND a.snapshot_name=($2).snapshot_name
                AND a.consistent_lsn=($2).consistent_lsn AND a.rows_copied=$4
                AND a.input_bytes=$5 AND a.table_count=cardinality(($1).source_tables))
             FROM ONLY %1$I.snapshot_state a)
        AND (SELECT array_agg(t.source_relation ORDER BY t.source_relation)=($1).source_tables
                AND bool_and((t.rows_copied=a.copied_rows AND t.input_bytes=a.copied_bytes) IS TRUE)
             FROM ONLY %1$I.snapshot_tables t
             LEFT JOIN lake_replication.native_snapshot_activations a
               ON a.attempt_id=($2).attempt_id AND a.source_relation=t.source_relation)
        ,(SELECT replay_lsn FROM ONLY %1$I.stream WHERE id=1)
    $check$,scope) INTO control_matches,live_floor USING registration,keeper,p_managed,total_rows,total_bytes;
    IF control_matches IS NOT TRUE THEN
        RAISE EXCEPTION 'native snapshot recovery control state does not match' USING ERRCODE='55000';
    END IF;
    IF NOT EXISTS (
        SELECT FROM pg_replication_slots s
        WHERE s.slot_name=registration.slot_name AND s.datoid=registration.database_oid
          AND s.slot_type='logical' AND s.plugin='pgoutput'
          AND NOT s.temporary AND NOT s.active AND NOT s.failover AND NOT s.synced
          AND s.invalidation_reason IS NULL AND s.wal_status IN ('reserved','extended')
          AND s.restart_lsn<=s.confirmed_flush_lsn AND s.confirmed_flush_lsn<=live_floor
    ) THEN
        RAISE EXCEPTION 'native snapshot recovery retained slot cannot replay from the activation boundary'
            USING ERRCODE='55000';
    END IF;
    RETURN receipt_targets[1];
END $$;
REVOKE ALL ON FUNCTION lake_replication.check_native_snapshot_dispatch(bigint,bigint,bigint,oid,boolean) FROM PUBLIC;

-- A recovery probe is deliberately stricter than admission after CDC has run.
CREATE FUNCTION lake_replication.verify_native_snapshot_activation(
    p_subscription bigint,p_generation bigint,p_attempt bigint,p_source oid
) RETURNS oid LANGUAGE sql SET search_path=pg_catalog,pg_temp AS $$
    SELECT lake_replication.check_native_snapshot_dispatch($1,$2,$3,$4,false)
$$;
REVOKE ALL ON FUNCTION lake_replication.verify_native_snapshot_activation(bigint,bigint,bigint,oid) FROM PUBLIC;
