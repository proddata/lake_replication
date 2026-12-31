-- Inspect stored frozen shapes without opening source or target data relations.
CREATE FUNCTION lake_replication.native_schema_status(p_subscription bigint)
RETURNS TABLE(source_oid oid, target_oid oid, status text, issues text[], nullable_append_columns name[])
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    registration lake_replication.native_registration%ROWTYPE;
    scope name;
    mapped_sources oid[];
    mapped_targets oid[];
    claimed_targets oid[];
    publication_changed boolean;
BEGIN
    SELECT * INTO registration FROM lake_replication.native_registration
    WHERE subscription_id=p_subscription;
    IF NOT FOUND THEN
        RETURN QUERY SELECT NULL::oid,NULL::oid,'unregistered',ARRAY[]::text[],ARRAY[]::name[];
        RETURN;
    END IF;

    SELECT ARRAY(SELECT i.target_oid FROM lake_replication.native_target_identity i
                 WHERE i.subscription_id=p_subscription ORDER BY i.target_oid) INTO claimed_targets;
    IF registration.control_namespace IS NULL AND cardinality(claimed_targets)=0 THEN
        RETURN QUERY SELECT NULL::oid,NULL::oid,'not_activated',ARRAY[]::text[],ARRAY[]::name[];
        RETURN;
    END IF;

    SELECT ns.nspname INTO scope FROM pg_namespace ns
    JOIN pg_class c ON c.relnamespace=ns.oid AND c.relname='mapping'
    WHERE ns.oid=registration.control_namespace AND ns.nspname='lake_direct_' || p_subscription
      AND ns.nspowner=current_user::regrole::oid AND c.relowner=ns.nspowner AND c.relkind='r'
      AND (SELECT count(*) FROM pg_proc p WHERE p.pronamespace=ns.oid
           AND p.proname IN ('shape','descriptor') AND p.proowner=ns.nspowner
           AND p.prokind='f' AND p.pronargs=1 AND p.proargtypes[0]='regclass'::regtype
           AND p.prorettype='jsonb'::regtype)=2;
    IF NOT FOUND THEN
        RETURN QUERY SELECT NULL::oid,NULL::oid,'invalid_control',ARRAY['control_identity'],ARRAY[]::name[];
        RETURN;
    END IF;

    EXECUTE format('SELECT
        ARRAY(SELECT source_relation::oid FROM ONLY %1$I.mapping ORDER BY source_relation::oid),
        ARRAY(SELECT destination_relation::oid FROM ONLY %1$I.mapping ORDER BY destination_relation::oid)',scope)
    INTO mapped_sources,mapped_targets;
    IF cardinality(mapped_sources)=0 AND cardinality(claimed_targets)=0 THEN
        RETURN QUERY SELECT NULL::oid,NULL::oid,'not_activated',ARRAY[]::text[],ARRAY[]::name[];
        RETURN;
    ELSIF mapped_sources IS DISTINCT FROM registration.source_tables THEN
        RETURN QUERY SELECT NULL::oid,NULL::oid,'invalid_control',ARRAY['mapping_sources'],ARRAY[]::name[];
        RETURN;
    ELSIF NOT claimed_targets <@ mapped_targets THEN
        RETURN QUERY SELECT NULL::oid,NULL::oid,'invalid_control',ARRAY['unexpected_target_claim'],ARRAY[]::name[];
        RETURN;
    END IF;

    publication_changed := lake_replication.native_publication_tables(registration.publication_oid,registration.publication)
        IS DISTINCT FROM registration.source_tables;
    RETURN QUERY EXECUTE format($query$
        WITH observed AS (
            SELECT m.source_relation::oid AS source_oid,m.destination_relation::oid AS target_oid,
                   m.source_shape,m.descriptor,
                   %1$I.shape(m.source_relation) AS live_shape,%1$I.descriptor(m.source_relation) AS live_descriptor,
                   src.oid IS NULL AS source_missing,dst.oid IS NULL AS target_missing,
                   src.oid IS NOT NULL AND (src.relkind <> 'r' OR src.relrowsecurity OR src.relforcerowsecurity
                       OR EXISTS (SELECT FROM pg_inherits WHERE inhrelid=src.oid OR inhparent=src.oid)) AS source_contract_changed,
                   dst.oid IS NOT NULL AND (NOT (dst.oid=ANY($1))
                       OR dst.relnamespace IS DISTINCT FROM $2 OR ns.nspname IS DISTINCT FROM $3
                       OR dst.relname::text IS DISTINCT FROM m.descriptor->>'name') AS target_identity_changed,
                   dst.oid IS NOT NULL AND m.destination_shape IS DISTINCT FROM %1$I.shape(m.destination_relation)
                       AS target_shape_changed
            FROM ONLY %1$I.mapping m
            LEFT JOIN pg_class src ON src.oid=m.source_relation
            LEFT JOIN pg_class dst ON dst.oid=m.destination_relation
            LEFT JOIN pg_namespace ns ON ns.oid=dst.relnamespace
        ), classified AS (
            SELECT o.*,
                   array_remove(ARRAY[
                       CASE WHEN $4 THEN 'publication_changed' END,
                       CASE WHEN source_missing THEN 'source_missing' END,
                       CASE WHEN source_contract_changed THEN 'source_contract_changed' END,
                       CASE WHEN NOT source_missing AND source_shape IS DISTINCT FROM live_shape THEN 'source_shape_changed' END,
                       CASE WHEN NOT source_missing AND descriptor IS DISTINCT FROM live_descriptor THEN 'source_descriptor_changed' END,
                       CASE WHEN target_missing THEN 'target_missing' END,
                       CASE WHEN target_identity_changed THEN 'target_identity_changed' END,
                       CASE WHEN target_shape_changed THEN 'target_shape_changed' END],NULL) AS issues,
                   append.columns AS added_columns
            FROM observed o
            LEFT JOIN LATERAL (
                SELECT array_agg(a.attname ORDER BY a.attnum) AS columns
                FROM pg_attribute a
                LEFT JOIN pg_type t ON t.oid=a.atttypid
                WHERE a.attrelid=o.source_oid AND a.attnum>(o.source_shape->2->-1->>0)::smallint
                HAVING bool_and(NOT (t.oid IS NULL OR a.attisdropped OR a.attnotnull OR a.atthasdef OR a.atthasmissing
                                     OR a.attgenerated<>'' OR a.attidentity<>'' OR a.attcollation<>t.typcollation
                                     OR a.atttypid<>ALL(ARRAY['bool'::regtype,'int2'::regtype,'int4'::regtype,
                                         'int8'::regtype,'float4'::regtype,'float8'::regtype,'numeric'::regtype,
                                         'text'::regtype,'varchar'::regtype,'bpchar'::regtype,'bytea'::regtype,
                                         'date'::regtype,'timestamp'::regtype,'timestamptz'::regtype,
                                         'uuid'::regtype,'jsonb'::regtype]::oid[])
                                     OR (a.atttypid='numeric'::regtype AND (a.atttypmod<4
                                         OR ((a.atttypmod-4)>>16) NOT BETWEEN 1 AND 38
                                         OR ((a.atttypmod-4)&2047)>((a.atttypmod-4)>>16)))))
            ) append ON NOT ($4 OR source_missing OR source_contract_changed OR target_missing
                             OR target_identity_changed OR target_shape_changed)
                AND live_shape-2=source_shape-2
                AND live_descriptor-'columns'=descriptor-'columns'
                AND live_descriptor->>'replica_identity' IN ('d','i')
                AND NOT EXISTS (
                    SELECT FROM jsonb_array_elements(source_shape->2) WITH ORDINALITY old(col,position)
                    WHERE old.col IS DISTINCT FROM live_shape->2->(old.position::integer-1))
                AND NOT EXISTS (
                    SELECT FROM jsonb_array_elements(descriptor->'columns') WITH ORDINALITY old(col,position)
                    WHERE old.col IS DISTINCT FROM live_descriptor->'columns'->(old.position::integer-1)
                )
                AND NOT EXISTS (
                    SELECT FROM jsonb_array_elements(live_descriptor->'columns') WITH ORDINALITY live(col,position)
                    WHERE live.position>jsonb_array_length(descriptor->'columns')
                      AND live.col->>'flags' IS DISTINCT FROM '0'
                )
        )
        SELECT source_oid,target_oid,
               CASE WHEN cardinality(issues)=0 THEN 'unchanged'
                    WHEN added_columns IS NOT NULL THEN 'nullable_append_candidate' ELSE 'drift' END,
               issues,coalesce(added_columns,ARRAY[]::name[])
        FROM classified ORDER BY source_oid
    $query$,scope) USING claimed_targets,registration.target_namespace,registration.target_schema,publication_changed;
EXCEPTION WHEN undefined_table OR undefined_function OR invalid_schema_name THEN
    -- A concurrent control teardown can invalidate a catalog observation.
    RETURN QUERY SELECT NULL::oid,NULL::oid,'invalid_control',ARRAY['control_identity'],ARRAY[]::name[];
END $$;
REVOKE ALL ON FUNCTION lake_replication.native_schema_status(bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.native_schema_status(bigint) TO lake_replication_admin;

-- Pin source writers before inspecting or changing the frozen schema.
CREATE FUNCTION lake_replication.lock_native_schema_sources(registration lake_replication.native_registration)
RETURNS void LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    source_table record;
BEGIN
    -- The advisory key is (0x4C534243, source_oid - 2^31). pg_locks exposes
    -- the second signed int32 as unsigned, which flips the OID's sign bit.
    IF EXISTS (
        SELECT FROM unnest(registration.source_tables) AS source(relation)
        WHERE NOT EXISTS (
            SELECT FROM pg_locks l WHERE l.locktype='advisory' AND l.pid=pg_backend_pid()
              AND l.database=registration.database_oid AND l.classid=0x4C534243
              AND l.objid=(source.relation::bigint # 2147483648)::oid AND l.objsubid=2
              AND l.mode='ExclusiveLock' AND l.granted
        )
    ) THEN
        RAISE EXCEPTION 'native schema check requires the writer fence on every source table'
            USING ERRCODE='55000';
    END IF;
    FOR source_table IN
        SELECT c.oid,n.nspname,c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE c.oid=ANY(registration.source_tables) AND c.relkind='r' ORDER BY c.oid
    LOOP
        EXECUTE format('LOCK TABLE ONLY %I.%I IN SHARE MODE NOWAIT',source_table.nspname,source_table.relname);
    END LOOP;
    IF EXISTS (
        SELECT FROM unnest(registration.source_tables) AS source(relation)
        WHERE NOT EXISTS (
            SELECT FROM pg_locks l WHERE l.locktype='relation' AND l.pid=pg_backend_pid()
              AND l.database=registration.database_oid AND l.relation=source.relation
              AND l.mode='ShareLock' AND l.granted
        )
    ) THEN
        RAISE EXCEPTION 'native schema check could not pin every registered source table' USING ERRCODE='55000';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.lock_native_schema_sources(lake_replication.native_registration) FROM PUBLIC;

-- Revalidate the stopped stream and pin it for the current transaction.
CREATE FUNCTION lake_replication.lock_native_schema_boundary(p_subscription bigint, p_verified_boundary pg_lsn)
RETURNS void LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    registration lake_replication.native_registration%ROWTYPE;
    launch lake_replication.worker_launch_config%ROWTYPE;
    scope name;
    receipt_ok boolean;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' OR pg_is_in_recovery()
       OR p_verified_boundary IS NULL OR p_verified_boundary <= '0/0'::pg_lsn THEN
        RAISE EXCEPTION 'native schema check requires READ COMMITTED on the primary and a verified WAL boundary'
            USING ERRCODE='55000';
    END IF;

    PERFORM FROM lake_replication.service_status
    WHERE subscription_id=p_subscription AND desired_state='stopped'
      AND state='stopped' AND supervisor_pid IS NULL
    FOR NO KEY UPDATE NOWAIT;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native schema check requires a stopped service' USING ERRCODE='55000';
    END IF;
    SELECT * INTO launch FROM lake_replication.worker_launch_config
    WHERE subscription_id=p_subscription AND publication_mode='native' AND desired_state='stopped'
      AND native_failure IS NULL
    FOR UPDATE NOWAIT;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native schema check requires a healthy stopped launch' USING ERRCODE='55000';
    END IF;
    SELECT * INTO registration FROM lake_replication.native_registration
    WHERE subscription_id=p_subscription AND NOT running AND generation=launch.config_generation
      AND slot_state='ready' AND slot_name::text=launch.slot_name AND publication::text=launch.publication_name
      AND target_schema::text=launch.destination_schema
      AND launch.source_database=current_database() AND launch.destination_database=current_database()
      AND system_identifier=(pg_control_system()).system_identifier::numeric
      AND database_oid=(SELECT oid FROM pg_database WHERE datname=current_database())
      AND timeline=(pg_control_checkpoint()).timeline_id
    FOR UPDATE NOWAIT;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native schema check requires the original stopped registration' USING ERRCODE='55000';
    END IF;

    PERFORM lake_replication.lock_native_schema_sources(registration);
    PERFORM FROM lake_replication.native_publication_fence WHERE id FOR SHARE NOWAIT;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native schema check could not pin the publication' USING ERRCODE='55000';
    END IF;

    SELECT n.nspname INTO scope FROM pg_namespace n
    JOIN pg_class stream ON stream.relnamespace=n.oid AND stream.relname='stream'
    JOIN pg_class snapshot ON snapshot.relnamespace=n.oid AND snapshot.relname='snapshot_state'
    WHERE n.oid=registration.control_namespace AND n.nspname='lake_direct_' || p_subscription
      AND n.nspowner=current_user::regrole::oid
      AND stream.relowner=n.nspowner AND stream.relkind='r'
      AND snapshot.relowner=n.nspowner AND snapshot.relkind='r';
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native schema check requires an activated control schema' USING ERRCODE='55000';
    END IF;
    EXECUTE format($query$
        SELECT EXISTS (
            SELECT FROM ONLY %1$I.stream s JOIN ONLY %1$I.snapshot_state a USING (id)
            WHERE s.id=1 AND s.slot_name=$1 AND s.publication=$2
              AND s.system_identifier=$3 AND s.database_oid=$4 AND s.timeline=$5
              AND a.consistent_lsn<=$6 AND s.published_lsn=$6 AND s.replay_lsn=$6
        )
    $query$,scope) INTO receipt_ok USING registration.slot_name,registration.publication,
        registration.system_identifier::text,registration.database_oid,registration.timeline,p_verified_boundary;
    IF NOT receipt_ok OR NOT EXISTS (
        SELECT FROM pg_replication_slots
        WHERE slot_name=registration.slot_name AND plugin='pgoutput' AND slot_type='logical'
          AND datoid=registration.database_oid AND NOT temporary AND NOT active
          AND invalidation_reason IS NULL AND wal_status IN ('reserved','extended')
          AND confirmed_flush_lsn=p_verified_boundary AND restart_lsn<=confirmed_flush_lsn
    ) THEN
        RAISE EXCEPTION 'native schema check requires an inactive healthy slot and receipt at the verified boundary'
            USING ERRCODE='55000';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.lock_native_schema_boundary(bigint,pg_lsn) FROM PUBLIC;

-- Revalidate an externally established quiet boundary. The cooperative fence
-- must already have covered the drain because SHARE blocks the running publisher.
CREATE FUNCTION lake_replication.check_native_nullable_append(p_subscription bigint, p_verified_boundary pg_lsn)
RETURNS TABLE(source_oid oid, target_oid oid, nullable_append_columns name[])
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM lake_replication.lock_native_schema_boundary(p_subscription,p_verified_boundary);

    RETURN QUERY
    WITH comparison AS MATERIALIZED (SELECT * FROM lake_replication.native_schema_status(p_subscription))
    SELECT c.source_oid,c.target_oid,c.nullable_append_columns
    FROM comparison c
    WHERE c.status='nullable_append_candidate'
      AND NOT EXISTS (SELECT FROM comparison WHERE status NOT IN ('unchanged','nullable_append_candidate'))
    ORDER BY c.source_oid;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native schema check requires a nullable append with no other frozen schema drift'
            USING ERRCODE='55000';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.check_native_nullable_append(bigint,pg_lsn) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.check_native_nullable_append(bigint,pg_lsn) TO lake_replication_admin;

-- Private transactional proof for a cutover that starts from frozen schemas.
-- The marker is a flushed WAL endpoint, not a publication receipt. Peeking
-- through it must find no source changes after the existing durable receipt.
CREATE FUNCTION lake_replication.prove_native_schema_boundary(p_subscription bigint, p_verified_boundary pg_lsn)
RETURNS void LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    registration lake_replication.native_registration%ROWTYPE;
    slot_restart pg_lsn;
    endpoint pg_lsn;
    marker_seen boolean;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' OR pg_is_in_recovery()
       OR pg_current_xact_id_if_assigned() IS NOT NULL
       OR p_verified_boundary IS NULL OR p_verified_boundary <= '0/0'::pg_lsn THEN
        RAISE EXCEPTION 'native schema boundary proof requires a fresh READ COMMITTED transaction on the primary'
            USING ERRCODE='55000';
    END IF;

    -- Reads and table locks leave the backend without a transaction ID for
    -- logical decoding. Keep the registration and publication from changing
    -- before the regular lifecycle and receipt locks can be taken.
    LOCK TABLE lake_replication.native_registration IN SHARE MODE NOWAIT;
    LOCK TABLE lake_replication.native_publication_fence IN SHARE MODE NOWAIT;
    SELECT * INTO registration FROM lake_replication.native_registration
    WHERE subscription_id=p_subscription AND NOT running AND slot_state='ready'
      AND system_identifier=(pg_control_system()).system_identifier::numeric
      AND database_oid=(SELECT oid FROM pg_database WHERE datname=current_database())
      AND timeline=(pg_control_checkpoint()).timeline_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native schema boundary proof requires the original stopped registration'
            USING ERRCODE='55000';
    END IF;
    PERFORM lake_replication.lock_native_schema_sources(registration);
    SELECT restart_lsn INTO slot_restart FROM pg_replication_slots
    WHERE slot_name=registration.slot_name AND datoid=registration.database_oid
      AND plugin='pgoutput' AND slot_type='logical' AND NOT temporary AND NOT active
      AND invalidation_reason IS NULL AND wal_status IN ('reserved','extended')
      AND confirmed_flush_lsn=p_verified_boundary AND restart_lsn<=confirmed_flush_lsn;
    IF NOT FOUND OR EXISTS (SELECT FROM lake_replication.native_schema_status(p_subscription)
                            WHERE status<>'unchanged') THEN
        RAISE EXCEPTION 'native schema boundary proof requires frozen schemas and the confirmed inactive slot'
            USING ERRCODE='55000';
    END IF;

    -- SHARE on every source conflicts with ordinary and prepared writers.
    -- Flushing this marker covers earlier asynchronous commits too.
    endpoint := pg_logical_emit_message(false,'lake_replication.schema_cutover.v1',p_subscription::text,true);
    -- PostgreSQL starts at restart_lsn and checks its output limit only
    -- between WAL records, so cap the input span as well.
    IF endpoint-slot_restart NOT BETWEEN 1 AND 64*1024*1024 THEN
        RAISE EXCEPTION 'native schema boundary proof exceeds its 64 MiB WAL scan limit'
            USING ERRCODE='55000';
    END IF;
    -- Ignore older nontransactional markers, including markers from aborted
    -- rehearsals. Native capture leaves pgoutput's messages option disabled.
    SELECT bool_or(lsn=endpoint) AND bool_and(get_byte(data,0)=ascii('M') AND get_byte(data,1)=0)
    INTO marker_seen FROM pg_logical_slot_peek_binary_changes(
        registration.slot_name,endpoint,1024,'proto_version','1',
        'publication_names',quote_ident(registration.publication),'messages','true','origin','any');
    IF marker_seen IS DISTINCT FROM true THEN
        RAISE EXCEPTION 'native schema boundary proof found pending output or could not decode its endpoint'
            USING ERRCODE='55000';
    END IF;

    -- Recheck all positions and take the lifecycle row locks before allowing
    -- source DDL into this transaction. No slot feedback is sent by the proof.
    PERFORM lake_replication.lock_native_schema_boundary(p_subscription,p_verified_boundary);
END $$;
REVOKE ALL ON FUNCTION lake_replication.prove_native_schema_boundary(bigint,pg_lsn) FROM PUBLIC;

-- Private owner rehearsal only. Keep DDL and the mapping update in the same
-- transaction, so an error at any point rolls both catalog changes back.
CREATE FUNCTION lake_replication.append_native_nullable_text(
    p_subscription bigint, p_boundary pg_lsn, p_source regclass, p_column text)
RETURNS oid LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    destination oid;
    scope name := 'lake_direct_' || p_subscription;
    changed bigint;
    candidate record;
BEGIN
    IF p_column IS NULL OR p_column='' OR octet_length(p_column)>current_setting('max_identifier_length')::int THEN
        RAISE EXCEPTION 'invalid native append column name' USING ERRCODE='42602';
    END IF;
    PERFORM lake_replication.prove_native_schema_boundary(p_subscription,p_boundary);
    SELECT target_oid INTO destination
    FROM lake_replication.native_schema_status(p_subscription)
    WHERE source_oid=p_source AND status='unchanged';
    IF NOT FOUND THEN
        RAISE EXCEPTION 'native append requires a registered source table' USING ERRCODE='55000';
    END IF;
    EXECUTE format('LOCK TABLE ONLY %s IN ACCESS EXCLUSIVE MODE NOWAIT',p_source);
    IF lake_replication.lock_insert_group_targets(ARRAY[destination::regclass]) IS NOT TRUE
       OR NOT EXISTS (SELECT FROM lake_replication.native_schema_status(p_subscription)
                      WHERE source_oid=p_source AND target_oid=destination AND status='unchanged') THEN
        RAISE EXCEPTION 'native append requires the original local Iceberg target' USING ERRCODE='55000';
    END IF;

    EXECUTE format('ALTER TABLE ONLY %s ADD COLUMN %I pg_catalog.text',p_source,p_column);
    SELECT * INTO STRICT candidate
    FROM lake_replication.check_native_nullable_append(p_subscription,p_boundary);
    IF candidate.source_oid IS DISTINCT FROM p_source::oid OR candidate.target_oid IS DISTINCT FROM destination
       OR candidate.nullable_append_columns IS DISTINCT FROM ARRAY[p_column::name] THEN
        RAISE EXCEPTION 'unexpected native append candidate' USING ERRCODE='55000';
    END IF;
    EXECUTE format('ALTER TABLE %s ADD COLUMN %I pg_catalog.text',destination::regclass,p_column);
    IF NOT EXISTS (
        SELECT FROM pg_attribute
        WHERE attrelid=destination AND attname=p_column::name AND attnum>0 AND NOT attisdropped
          AND atttypid='text'::regtype AND atttypmod=-1 AND attcollation='default'::regcollation
          AND NOT attnotnull AND NOT atthasdef AND NOT atthasmissing AND attgenerated='' AND attidentity=''
    ) THEN
        RAISE EXCEPTION 'native append could not verify its nullable text column on the registered target'
            USING ERRCODE='55000';
    END IF;
    EXECUTE format($query$
        UPDATE ONLY %1$I.mapping SET descriptor=%1$I.descriptor(source_relation),
            source_shape=%1$I.shape(source_relation),destination_shape=%1$I.shape(destination_relation)
        WHERE source_relation=$1 AND destination_relation=$2
    $query$,scope) USING p_source,destination;
    GET DIAGNOSTICS changed = ROW_COUNT;
    IF changed<>1 OR EXISTS (SELECT FROM lake_replication.native_schema_status(p_subscription)
                             WHERE status IS DISTINCT FROM 'unchanged') THEN
        RAISE EXCEPTION 'native append could not refresh the frozen mapping' USING ERRCODE='55000';
    END IF;
    RETURN destination;
END $$;
REVOKE ALL ON FUNCTION lake_replication.append_native_nullable_text(bigint,pg_lsn,regclass,text) FROM PUBLIC;
