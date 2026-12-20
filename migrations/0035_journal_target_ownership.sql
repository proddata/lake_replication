BEGIN;

-- Serialize direct metadata writes as well as calls through binding functions.
-- Multiple schema versions of one source relation share a claim.
CREATE TABLE lake_replication.journal_target_ownership (
    target_oid oid PRIMARY KEY,
    subscription_id bigint NOT NULL REFERENCES lake_replication.subscriptions ON DELETE CASCADE,
    remote_relation_id oid NOT NULL
);
REVOKE ALL ON lake_replication.journal_target_ownership FROM PUBLIC;

-- Refuse ambiguous upgrades atomically. Never select an arbitrary owner.
LOCK TABLE lake_replication.relations IN SHARE ROW EXCLUSIVE MODE;
INSERT INTO lake_replication.journal_target_ownership
SELECT DISTINCT destination_relation::oid, subscription_id, remote_relation_id
FROM lake_replication.relations
WHERE destination_relation IS NOT NULL
ORDER BY 1, 2, 3;

CREATE FUNCTION lake_replication.claim_journal_target()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF NEW.destination_relation IS NULL THEN
        RETURN NEW;
    END IF;
    INSERT INTO lake_replication.journal_target_ownership AS claim
        VALUES (NEW.destination_relation::oid, NEW.subscription_id, NEW.remote_relation_id)
    ON CONFLICT (target_oid) DO UPDATE SET target_oid = EXCLUDED.target_oid
        WHERE claim.subscription_id = EXCLUDED.subscription_id
          AND claim.remote_relation_id = EXCLUDED.remote_relation_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'journal target is owned by another source relation' USING ERRCODE='55000';
    END IF;
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION lake_replication.claim_journal_target() FROM PUBLIC;
CREATE TRIGGER claim_journal_target
BEFORE INSERT OR UPDATE OF destination_relation, subscription_id, remote_relation_id ON lake_replication.relations
FOR EACH ROW EXECUTE FUNCTION lake_replication.claim_journal_target();

COMMIT;
