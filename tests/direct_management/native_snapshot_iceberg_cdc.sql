-- Private bridge for the installed 829bffc receipt shape. Only the fixture
-- owner may run this function, while the real managed registration is stopped.
CREATE FUNCTION __copy__.activate_for_cdc(p_attempt text,p_generation bigint)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    keeper __copy__.keeper%ROWTYPE;
    prepared __copy__.iceberg_activation%ROWTYPE;
    registration lake_replication.native_registration%ROWTYPE;
    native_scope name;
    input_bytes bigint;
    retained pg_replication_slots%ROWTYPE;
BEGIN
    IF current_setting('synchronous_commit') <> 'on' OR pg_is_in_recovery() THEN
        RAISE EXCEPTION 'fixture activation needs a primary and synchronous commit' USING ERRCODE='55000';
    END IF;
    IF NOT __copy__.activate_iceberg(p_attempt,p_generation) THEN RETURN false; END IF;
    SELECT * INTO STRICT keeper FROM __copy__.keeper WHERE attempt=p_attempt;
    SELECT * INTO STRICT prepared FROM __copy__.iceberg_activation WHERE attempt=p_attempt;
    SELECT * INTO STRICT registration FROM lake_replication.native_registration
    WHERE subscription_id=prepared.subscription_id;
    SELECT * INTO STRICT retained FROM pg_replication_slots WHERE slot_name=registration.slot_name;
    IF registration.control_namespace IS NOT NULL
       OR registration.system_identifier<>(pg_control_system()).system_identifier::numeric
       OR registration.timeline<>(pg_control_checkpoint()).timeline_id
       OR registration.source_tables IS DISTINCT FROM ARRAY['__copy__.source_rows'::regclass::oid]
       OR lake_replication.native_publication_tables(registration.publication_oid,registration.publication)
             IS DISTINCT FROM registration.source_tables
       OR EXISTS (SELECT FROM lake_replication.native_snapshot_reservations
                  WHERE subscription_id=prepared.subscription_id)
       OR retained.datoid IS DISTINCT FROM registration.database_oid OR retained.plugin<>'pgoutput'
       OR retained.temporary OR retained.active OR retained.failover OR retained.synced
       OR retained.invalidation_reason IS NOT NULL OR retained.wal_status IS NULL
       OR retained.wal_status NOT IN ('reserved','extended')
       OR retained.restart_lsn IS NULL OR retained.confirmed_flush_lsn IS NULL
       OR retained.restart_lsn>retained.confirmed_flush_lsn
       OR retained.confirmed_flush_lsn>prepared.consistent_lsn THEN
        RAISE EXCEPTION 'fixture control identity or retained slot differs' USING ERRCODE='55000';
    END IF;

    LOCK TABLE ONLY __copy__.source_rows IN ACCESS SHARE MODE;
    SELECT coalesce(sum(pg_column_size(to_jsonb(s))),0) INTO input_bytes
    FROM (SELECT id,note FROM __copy__.staged WHERE attempt=p_attempt) s;
    native_scope := 'lake_direct_' || prepared.subscription_id;
    PERFORM lake_replication.install_native_control(prepared.subscription_id);
    UPDATE lake_replication.native_registration SET control_namespace=to_regnamespace(native_scope::text)
    WHERE subscription_id=prepared.subscription_id;
    EXECUTE format('INSERT INTO %1$I.mapping VALUES ($1::regclass,$2::regclass,
                  %1$I.descriptor($1::regclass),%1$I.shape($1::regclass),%1$I.shape($2::regclass))',native_scope)
    USING keeper.source,prepared.target_oid;
    EXECUTE format('INSERT INTO %I.snapshot_tables(source_relation,rows_copied,input_bytes)
                    VALUES ($1,$2,$3)',native_scope) USING keeper.source,prepared.row_count,input_bytes;
    EXECUTE format('INSERT INTO %I.snapshot_state(id,snapshot_name,consistent_lsn,rows_copied,input_bytes,table_count)
                    VALUES (1,$1,$2,$3,$4,1)',native_scope)
    USING keeper.snapshot_name,prepared.consistent_lsn,prepared.row_count,input_bytes;
    EXECUTE format('INSERT INTO %I.stream(id,slot_name,publication,system_identifier,database_oid,timeline,published_lsn,replay_lsn)
                    VALUES (1,$1,$2,$3,$4,$5,$6,$6)',native_scope)
    USING registration.slot_name,registration.publication,registration.system_identifier::text,
          registration.database_oid,registration.timeline,prepared.consistent_lsn;

    -- Verify the private keeper again at the handoff. The fixture holds the
    -- guard/exporter until the activating transaction has completed.
    IF NOT __copy__.check_attempt(p_attempt,p_generation)
       OR NOT EXISTS (SELECT FROM pg_replication_slots s
                      WHERE s.slot_name=keeper.temporary_slot AND s.active_pid=keeper.exporter_pid
                        AND s.datoid=registration.database_oid AND s.temporary AND s.plugin='pgoutput'
                        AND s.invalidation_reason IS NULL AND s.confirmed_flush_lsn=prepared.consistent_lsn) THEN
        RAISE EXCEPTION 'fixture lost its original export before CDC handoff' USING ERRCODE='55000';
    END IF;
    RETURN true;
END $$;

REVOKE ALL ON FUNCTION __copy__.activate_for_cdc(text,bigint) FROM PUBLIC;
