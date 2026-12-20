-- Synthetic boundaries only inside this transaction. Never acknowledge them.
BEGIN;
DO $$
DECLARE
    base pg_lsn := (SELECT published_lsn FROM lake_direct.stream);
    meta jsonb := jsonb_build_object('remote_relation_id','public.a'::regclass::oid::bigint,
                                    'relation_schema_version',1);
    ins jsonb := meta || '{"operation":"insert","new_tuple":{"id":"500","note":"first"}}';
    del jsonb := meta || '{"operation":"delete","old_tuple":{"id":"500"}}';
    cancel jsonb := jsonb_build_array(ins,del);
    payload jsonb := jsonb_build_array(ins,meta ||
        '{"operation":"update","old_tuple":{"id":"500"},"new_tuple":{"id":"500","note":null}}');
    trial record;
BEGIN
    FOR trial IN SELECT * FROM (VALUES
        (replace(cancel::text,'500','1')::jsonb,'initial state mismatch%'),
        (jsonb_build_array(del),'initial state mismatch%'),
        (cancel || jsonb_build_array(ins),'key reuse%'),
        (jsonb_set(payload,'{1,new_tuple,id}','"501"'),'unsupported fold change'),
        (payload #- '{1,new_tuple,note}','unsupported fold change'),
        (jsonb_build_array(meta || '{"operation":"truncate"}'),'unsupported fold change')
    ) AS cases(changes,expected) LOOP
        BEGIN
            PERFORM lake_direct.publish(base,base+1,base+2,trial.changes,1);
            RAISE EXCEPTION 'invalid input accepted';
        EXCEPTION WHEN raise_exception THEN
            IF SQLERRM NOT LIKE trial.expected THEN RAISE; END IF;
        END;
    END LOOP;
    IF NOT lake_direct.publish(base,base+1,base+2,cancel,2) THEN
        RAISE EXCEPTION 'canceled batch missing';
    END IF;
    IF NOT lake_direct.publish(base+2,base+4,base+5,payload,2) THEN
        RAISE EXCEPTION 'first publication missing';
    END IF;
    IF lake_direct.publish(base+2,base+4,base+5,payload,2) THEN
        RAISE EXCEPTION 'retry applied twice';
    END IF;
    FOR trial IN SELECT * FROM (VALUES
        (base+2,base+4,replace(payload::text,'first','different')::jsonb,2),
        (base,base+4,payload,2), (base+2,base+3,payload,2), (base+2,base+4,payload,1)
    ) AS cases(prev,commit_pos,changes,n) LOOP
        BEGIN
            PERFORM lake_direct.publish(trial.prev,trial.commit_pos,base+5,trial.changes,trial.n);
            RAISE EXCEPTION 'conflicting retry accepted';
        EXCEPTION WHEN raise_exception THEN
            IF SQLERRM <> 'stale or conflicting publication boundary' THEN RAISE; END IF;
        END;
    END LOOP;
    IF NOT EXISTS (SELECT FROM lake_direct.stream WHERE published_lsn=base+5
                   AND commits=36 AND publications=3) THEN RAISE EXCEPTION 'incorrect progress'; END IF;
END $$;
ROLLBACK;
