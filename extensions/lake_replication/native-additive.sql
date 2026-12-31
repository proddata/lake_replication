-- The source already holds AccessExclusiveLock. Mirror the append in that
-- transaction, including its descriptor history. Never move either WAL floor.
CREATE FUNCTION lake_replication.mirror_native_append()
RETURNS event_trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    binding record;
    candidate record;
    scope name;
    col record;
    changed bigint;
BEGIN
    FOR binding IN
        SELECT DISTINCT n.subscription_id,cmd.objid AS source_oid
        FROM pg_event_trigger_ddl_commands() cmd
        JOIN lake_replication.native_registration n ON cmd.objid=ANY(n.source_tables)
        WHERE cmd.classid='pg_class'::regclass AND n.schema_evolution='additive'
          AND EXISTS (SELECT FROM lake_replication.native_target_identity i
                      WHERE i.subscription_id=n.subscription_id)
        ORDER BY 1,2
    LOOP
        scope := 'lake_direct_' || binding.subscription_id;
        SELECT * INTO STRICT candidate
        FROM lake_replication.native_schema_status(binding.subscription_id)
        WHERE source_oid=binding.source_oid;
        IF candidate.status='unchanged' THEN CONTINUE; END IF;
        IF candidate.status IS DISTINCT FROM 'nullable_append_candidate'
           OR NOT EXISTS (SELECT FROM pg_locks WHERE pid=pg_backend_pid() AND locktype='relation'
                          AND relation=binding.source_oid AND mode='AccessExclusiveLock' AND granted)
           OR current_setting('transaction_isolation')<>'read committed'
           OR lake_replication.lock_insert_group_targets(ARRAY[candidate.target_oid::regclass]) IS NOT TRUE THEN
            RAISE EXCEPTION 'native additive replication requires a nullable append on the original mirror'
                USING ERRCODE='55000';
        END IF;
        -- Lock acquisition can wait behind target DDL. Recheck the binding
        -- and the complete frozen target shape before accepting any change.
        IF NOT EXISTS (
            SELECT FROM lake_replication.native_schema_status(binding.subscription_id) s
            JOIN pg_class t ON t.oid=s.target_oid
            WHERE s.source_oid=binding.source_oid AND s.target_oid=candidate.target_oid
              AND t.relowner=current_user::regrole AND s.status='nullable_append_candidate'
              AND s.nullable_append_columns=candidate.nullable_append_columns
        ) THEN
            RAISE EXCEPTION 'native additive target changed during admission' USING ERRCODE='55000';
        END IF;
        EXECUTE format('INSERT INTO %1$I.descriptor_history SELECT source_relation, descriptor
                        FROM ONLY %1$I.mapping WHERE source_relation=$1 AND destination_relation=$2',scope)
            USING binding.source_oid,candidate.target_oid;
        FOR col IN
            SELECT attname,atttypid,atttypmod,attcollation FROM pg_attribute
            WHERE attrelid=binding.source_oid AND attname=ANY(candidate.nullable_append_columns)
              AND attnum>0 AND NOT attisdropped ORDER BY attnum
        LOOP
            -- native_schema_status checks the bootstrap built-in type list,
            -- numeric precision/scale and collation while the heap is locked.
            -- Render only catalog types, preserving length and precision.
            EXECUTE format('ALTER TABLE %s ADD COLUMN %I %s',candidate.target_oid::regclass,
                           col.attname,format_type(col.atttypid,col.atttypmod));
            IF NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid=candidate.target_oid
                AND attname=col.attname AND atttypid=col.atttypid AND atttypmod=col.atttypmod
                AND attcollation=col.attcollation AND attnum>0 AND NOT attisdropped AND NOT attnotnull
                AND NOT atthasdef AND NOT atthasmissing AND attidentity='' AND attgenerated='') THEN
                RAISE EXCEPTION 'native additive target column verification failed' USING ERRCODE='55000';
            END IF;
        END LOOP;
        EXECUTE format($query$
            UPDATE ONLY %1$I.mapping SET descriptor=%1$I.descriptor(source_relation),
                source_shape=%1$I.shape(source_relation),destination_shape=%1$I.shape(destination_relation)
            WHERE source_relation=$1 AND destination_relation=$2
        $query$,scope) USING binding.source_oid,candidate.target_oid;
        GET DIAGNOSTICS changed = ROW_COUNT;
        IF changed<>1 OR NOT EXISTS (SELECT FROM lake_replication.native_schema_status(binding.subscription_id)
            WHERE source_oid=binding.source_oid AND target_oid=candidate.target_oid AND status='unchanged') THEN
            RAISE EXCEPTION 'native additive mapping verification failed' USING ERRCODE='55000';
        END IF;
    END LOOP;
END $$;
REVOKE ALL ON FUNCTION lake_replication.mirror_native_append() FROM PUBLIC;
CREATE EVENT TRIGGER mirror_native_append ON ddl_command_end
WHEN TAG IN ('ALTER TABLE') EXECUTE FUNCTION lake_replication.mirror_native_append();

-- ALTER TYPE ... USING can rewrite every row while leaving the same catalog
-- descriptor. Such rewrites are invisible to ordinary logical row decoding.
CREATE FUNCTION lake_replication.guard_native_additive_rewrite()
RETURNS event_trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF EXISTS (
        SELECT FROM lake_replication.native_registration n
        JOIN lake_replication.native_target_identity i USING(subscription_id)
        WHERE n.schema_evolution='additive' AND pg_event_trigger_table_rewrite_oid()=ANY(n.source_tables)
    ) THEN
        RAISE EXCEPTION 'native additive replication cannot mirror a table rewrite' USING ERRCODE='55000';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lake_replication.guard_native_additive_rewrite() FROM PUBLIC;
CREATE EVENT TRIGGER guard_native_additive_rewrite ON table_rewrite
WHEN TAG IN ('ALTER TABLE') EXECUTE FUNCTION lake_replication.guard_native_additive_rewrite();
