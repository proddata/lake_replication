-- Only the controller may create directories. This helper has no path inputs.
CREATE FUNCTION lake_replication.provision_native_spill(bigint,bigint,bigint)
RETURNS jsonb AS 'MODULE_PATHNAME','lake_replication_provision_native_spill'
LANGUAGE C STRICT VOLATILE;
REVOKE ALL ON FUNCTION lake_replication.provision_native_spill(bigint,bigint,bigint) FROM PUBLIC;

CREATE TABLE lake_replication.native_stream_configuration (
    subscription_id bigint PRIMARY KEY REFERENCES lake_replication.native_registration ON DELETE CASCADE,
    selector oid NOT NULL UNIQUE,
    worker_oid oid NOT NULL,
    settings jsonb NOT NULL
);
REVOKE ALL ON lake_replication.native_stream_configuration FROM PUBLIC;

-- Prevent a strategy change or a missing selector from silently changing the
-- publication protocol on the next launch.
CREATE FUNCTION lake_replication.check_native_stream_configuration()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    config lake_replication.native_stream_configuration%ROWTYPE;
BEGIN
    SELECT * INTO config FROM lake_replication.native_stream_configuration WHERE subscription_id=NEW.subscription_id;
    IF FOUND AND (NEW.publication_strategy <> 'ordered' OR NEW.worker_oid <> config.worker_oid
        OR NOT EXISTS (SELECT FROM pg_proc p WHERE p.oid=config.selector AND p.pronamespace=NEW.control_namespace
                       AND p.proname='stream_settings' AND p.pronargs=0 AND p.proowner=current_user::regrole::oid
                       AND p.prorettype='jsonb'::regtype AND NOT p.proretset)) THEN
        RAISE EXCEPTION 'configured native streaming requires the bound ordered control' USING ERRCODE='55000';
    END IF;
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION lake_replication.check_native_stream_configuration() FROM PUBLIC;
CREATE TRIGGER check_native_stream_configuration
    BEFORE UPDATE OF publication_strategy,worker_oid,control_namespace,running ON lake_replication.native_registration
    FOR EACH ROW WHEN (NEW.running OR NEW.publication_strategy IS DISTINCT FROM OLD.publication_strategy
        OR NEW.worker_oid IS DISTINCT FROM OLD.worker_oid OR NEW.control_namespace IS DISTINCT FROM OLD.control_namespace)
    EXECUTE FUNCTION lake_replication.check_native_stream_configuration();

CREATE FUNCTION lake_replication.configure_native_streaming(
    p_subscription bigint, p_enabled boolean, p_settings jsonb DEFAULT '{}'::jsonb
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    scope name := 'lake_direct_' || p_subscription;
    worker name;
    registration lake_replication.native_registration%ROWTYPE;
    config lake_replication.native_stream_configuration%ROWTYPE;
    receipt record;
    selector oid;
    calls text;
    limits jsonb;
    binding jsonb;
    step_bytes bigint;
    extent_bytes bigint;
    subscription_bytes bigint;
    filesystem_bytes bigint;
    min_free_bytes bigint;
BEGIN
    IF p_enabled IS NULL OR jsonb_typeof(p_settings) IS DISTINCT FROM 'object'
       OR (NOT p_enabled AND p_settings <> '{}'::jsonb) THEN
        RAISE EXCEPTION 'invalid native streaming configuration' USING ERRCODE='22023';
    END IF;
    IF p_settings - ARRAY['step_bytes','extent_bytes','subscription_bytes','filesystem_bytes','min_free_bytes'] <> '{}'::jsonb
       OR EXISTS (SELECT FROM jsonb_each(p_settings) j WHERE jsonb_typeof(j.value)<>'number'
                  OR j.value::text !~ '^[1-9][0-9]{0,12}$') THEN
        RAISE EXCEPTION 'expected positive integer native streaming limits' USING ERRCODE='22023';
    END IF;
    extent_bytes := coalesce((p_settings->>'extent_bytes')::bigint,16777216);
    step_bytes := coalesce((p_settings->>'step_bytes')::bigint,least(extent_bytes,1048576));
    subscription_bytes := coalesce((p_settings->>'subscription_bytes')::bigint,268435456);
    filesystem_bytes := coalesce((p_settings->>'filesystem_bytes')::bigint,1073741824);
    min_free_bytes := coalesce((p_settings->>'min_free_bytes')::bigint,67108864);
    IF step_bytes > extent_bytes OR extent_bytes > subscription_bytes OR subscription_bytes > 1073741824
       OR filesystem_bytes > 1099511627776 OR min_free_bytes > 1099511627776 OR step_bytes > filesystem_bytes THEN
        RAISE EXCEPTION 'invalid native streaming byte limits' USING ERRCODE='22023';
    END IF;

    -- Match service, launch and registration lock order used by native startup.
    PERFORM FROM lake_replication.service_status WHERE subscription_id=p_subscription
        AND desired_state='stopped' AND state='stopped' AND supervisor_pid IS NULL FOR NO KEY UPDATE;
    IF NOT FOUND OR pg_is_in_recovery() THEN
        RAISE EXCEPTION 'stop the native subscription before configuring streaming' USING ERRCODE='55000';
    END IF;
    SELECT n.* INTO registration FROM lake_replication.worker_launch_config l
        JOIN lake_replication.native_registration n USING(subscription_id)
        JOIN pg_namespace ns ON ns.oid=n.control_namespace
        WHERE l.subscription_id=p_subscription AND l.desired_state='stopped' AND l.publication_mode='native'
          AND l.config_generation=n.generation AND NOT n.running AND n.publication_strategy='ordered'
          AND n.slot_state='ready' AND n.system_identifier=(pg_control_system()).system_identifier::numeric
          AND n.database_oid=(SELECT oid FROM pg_database WHERE datname=current_database())
          AND n.timeline=(pg_control_checkpoint()).timeline_id AND ns.nspname=scope
          AND ns.nspowner=current_user::regrole::oid
        FOR UPDATE OF l,n;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'streaming requires a stopped ordered native subscription on its original primary' USING ERRCODE='55000';
    END IF;
    SELECT rolname INTO STRICT worker FROM pg_roles WHERE oid=registration.worker_oid;
    EXECUTE format('SELECT * FROM ONLY %I.stream WHERE id=1 FOR UPDATE',scope) INTO receipt;
    IF receipt.slot_name IS DISTINCT FROM registration.slot_name
       OR receipt.publication IS DISTINCT FROM registration.publication
       OR receipt.system_identifier IS DISTINCT FROM registration.system_identifier::text
       OR receipt.database_oid IS DISTINCT FROM registration.database_oid
       OR receipt.timeline IS DISTINCT FROM registration.timeline
       OR receipt.replay_lsn IS DISTINCT FROM receipt.published_lsn
       OR NOT EXISTS (SELECT FROM pg_replication_slots s
                     WHERE s.slot_name=registration.slot_name AND s.datoid=registration.database_oid
                       AND s.plugin='pgoutput' AND NOT s.active AND NOT s.temporary AND NOT s.failover AND NOT s.synced
                       AND s.invalidation_reason IS NULL AND s.restart_lsn<=s.confirmed_flush_lsn
                       AND s.confirmed_flush_lsn<=receipt.replay_lsn) THEN
        RAISE EXCEPTION 'streaming changes require an inactive retained slot and a complete native receipt' USING ERRCODE='55000';
    END IF;

    LOCK TABLE lake_replication.native_stream_configuration IN SHARE ROW EXCLUSIVE MODE;
    SELECT * INTO config FROM lake_replication.native_stream_configuration WHERE subscription_id=p_subscription;
    selector := to_regprocedure(format('%I.stream_settings()',scope));
    IF selector IS DISTINCT FROM config.selector OR config.worker_oid <> registration.worker_oid
       OR EXISTS (SELECT FROM pg_proc p WHERE p.pronamespace=registration.control_namespace
                  AND p.proname='stream_settings' AND (p.oid IS DISTINCT FROM selector OR p.proowner<>current_user::regrole::oid)) THEN
        RAISE EXCEPTION 'refusing to replace a private or mismatched streaming selector' USING ERRCODE='55000';
    END IF;
    calls := format('%1$I.stream_begin(pg_lsn), %1$I.stream_apply(jsonb),
        %1$I.stream_finish(pg_lsn,pg_lsn,pg_lsn,bigint,bigint,bigint,text), %1$I.stream_advance(pg_lsn),
        %1$I.stream_retire(bigint), %1$I.stream_predecessor(bigint,bigint)',scope);
    IF p_enabled THEN
        limits := jsonb_build_object('step_bytes',step_bytes,'extent_bytes',extent_bytes,
            'subscription_bytes',subscription_bytes,'filesystem_bytes',filesystem_bytes,'min_free_bytes',min_free_bytes);
        IF EXISTS (SELECT FROM lake_replication.native_stream_configuration c WHERE c.subscription_id<>p_subscription
                   AND c.settings - ARRAY['step_bytes','extent_bytes','root','registry','root_device','root_inode',
                                          'registry_device','registry_inode'] <> limits - ARRAY['step_bytes','extent_bytes']) THEN
            RAISE EXCEPTION 'managed subscriptions must use the same spill policy' USING ERRCODE='55000';
        END IF;
        binding := lake_replication.provision_native_spill(step_bytes,subscription_bytes,filesystem_bytes);
        IF EXISTS (SELECT FROM lake_replication.native_stream_configuration c WHERE NOT (c.settings @> binding)) THEN
            RAISE EXCEPTION 'managed spill directory identity changed' USING ERRCODE='55000';
        END IF;
        EXECUTE format('CREATE OR REPLACE FUNCTION %I.stream_settings() RETURNS jsonb LANGUAGE sql STABLE
            SET search_path=pg_catalog,pg_temp AS %L',scope,format('SELECT %L::jsonb',binding || limits));
        EXECUTE format('REVOKE ALL ON FUNCTION %I.stream_settings() FROM PUBLIC',scope);
        EXECUTE format('GRANT EXECUTE ON FUNCTION %I.stream_settings(), %s TO %I',scope,calls,worker);
        INSERT INTO lake_replication.native_stream_configuration
            VALUES(p_subscription,to_regprocedure(format('%I.stream_settings()',scope)),registration.worker_oid,binding || limits)
            ON CONFLICT (subscription_id) DO UPDATE SET settings=EXCLUDED.settings;
    ELSIF config.selector IS NOT NULL THEN
        EXECUTE format('REVOKE EXECUTE ON FUNCTION %s FROM %I',calls,worker);
        EXECUTE format('DROP FUNCTION %I.stream_settings()',scope);
        DELETE FROM lake_replication.native_stream_configuration WHERE subscription_id=p_subscription;
    END IF;
    UPDATE lake_replication.service_status SET native_spill_sample=NULL WHERE subscription_id=p_subscription;
END $$;
REVOKE ALL ON FUNCTION lake_replication.configure_native_streaming(bigint,boolean,jsonb) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lake_replication.configure_native_streaming(bigint,boolean,jsonb) TO lake_replication_admin;
