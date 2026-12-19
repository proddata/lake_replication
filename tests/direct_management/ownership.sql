-- N4 model only. Run with psql -X -v ON_ERROR_STOP=1 -f ownership.sql
-- in a disposable PostgreSQL 18 database. No extensions or permanent objects.
BEGIN;
CREATE TEMP TABLE model_launch (
    subscription_id bigint PRIMARY KEY,
    config_generation bigint NOT NULL CHECK (config_generation > 0),
    desired_state text NOT NULL CHECK (desired_state IN ('running', 'stopped'))
);
INSERT INTO model_launch VALUES (1, 7, 'running');
CREATE TEMP TABLE before_upgrade AS TABLE model_launch;
ALTER TABLE model_launch ADD COLUMN publication_path text NOT NULL DEFAULT 'journaled'
    CHECK (publication_path IN ('journaled', 'direct'));
ALTER TABLE model_launch ADD UNIQUE (subscription_id, publication_path);
CREATE TEMP TABLE model_progress (
    subscription_id bigint PRIMARY KEY,
    publication_path text NOT NULL DEFAULT 'direct' CHECK (publication_path = 'direct'),
    published_lsn pg_lsn NOT NULL,
    replay_lsn pg_lsn NOT NULL CHECK (replay_lsn <= published_lsn),
    FOREIGN KEY (subscription_id, publication_path)
        REFERENCES model_launch (subscription_id, publication_path)
);
-- All managed writers reserve targets, including journaled subscriptions.
CREATE TEMP TABLE model_claim (
    subscription_id bigint REFERENCES model_launch,
    source_relation regclass,
    destination_relation regclass UNIQUE NOT NULL,
    PRIMARY KEY (subscription_id, source_relation)
);
CREATE TEMP TABLE source_a (id int);
CREATE TEMP TABLE target_a (id int);
CREATE TEMP TABLE target_b (id int);
CREATE TEMP TABLE target_j (id int);
INSERT INTO model_launch VALUES (2, 1, 'running', 'direct'), (3, 1, 'running', 'direct');
INSERT INTO model_progress (subscription_id, published_lsn, replay_lsn)
    VALUES (2, '0/10', '0/10'), (3, '0/20', '0/20');
INSERT INTO model_claim VALUES (1,'source_a','target_j'), (2,'source_a','target_a');

-- Stand-in for management fencing plus a compare-and-set of both positions.
CREATE FUNCTION pg_temp.advance(p_id bigint, p_generation bigint, prior_end pg_lsn,
    prior_floor pg_lsn, new_end pg_lsn, new_floor pg_lsn) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM FROM model_launch WHERE subscription_id = p_id AND desired_state = 'running'
        AND config_generation = p_generation AND publication_path = 'direct' FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'fenced' USING ERRCODE = '55000'; END IF;
    UPDATE model_progress SET published_lsn = new_end, replay_lsn = new_floor
        WHERE subscription_id = p_id AND published_lsn = prior_end AND replay_lsn = prior_floor
          AND new_end >= prior_end AND new_floor >= prior_floor;
    IF NOT FOUND THEN RAISE EXCEPTION 'stale progress' USING ERRCODE = '40001'; END IF;
END $$;

DO $$
DECLARE target regclass;
BEGIN
    FOREACH target IN ARRAY ARRAY['target_a'::regclass, 'target_j'::regclass] LOOP
        BEGIN
            INSERT INTO model_claim VALUES (3,'source_a',target);
            RAISE EXCEPTION 'accepted duplicate target';
        EXCEPTION WHEN unique_violation THEN NULL; END;
    END LOOP;
    INSERT INTO model_claim VALUES (3,'source_a','target_b');
    BEGIN
        INSERT INTO model_progress (subscription_id,published_lsn,replay_lsn) VALUES (1,'0/1','0/1');
        RAISE EXCEPTION 'journal acquired direct state';
    EXCEPTION WHEN foreign_key_violation THEN NULL; END;
    PERFORM pg_temp.advance(2,1,'0/10','0/10','0/30','0/10');
    UPDATE model_launch SET desired_state='stopped', config_generation=2 WHERE subscription_id=2;
    BEGIN
        PERFORM pg_temp.advance(2,2,'0/30','0/10','0/40','0/40');
        RAISE EXCEPTION 'accepted stopped worker';
    EXCEPTION WHEN SQLSTATE '55000' THEN NULL; END;
    UPDATE model_launch SET desired_state='running' WHERE subscription_id=2;
    BEGIN
        PERFORM pg_temp.advance(2,1,'0/30','0/10','0/40','0/40');
        RAISE EXCEPTION 'accepted stale generation';
    EXCEPTION WHEN SQLSTATE '55000' THEN NULL; END;
    BEGIN
        PERFORM pg_temp.advance(2,2,'0/30','0/10','0/30','0/40');
        RAISE EXCEPTION 'accepted replay ahead of publication';
    EXCEPTION WHEN check_violation THEN NULL; END;
    PERFORM pg_temp.advance(2,2,'0/30','0/10','0/30','0/30');
    BEGIN
        PERFORM pg_temp.advance(2,2,'0/30','0/10','0/40','0/40');
        RAISE EXCEPTION 'accepted stale replay floor';
    EXCEPTION WHEN serialization_failure THEN NULL; END;
    PERFORM pg_temp.advance(3,1,'0/20','0/20','0/50','0/50');
    IF NOT EXISTS (SELECT FROM model_progress WHERE subscription_id=2
        AND published_lsn='0/30' AND replay_lsn='0/30') THEN
        RAISE EXCEPTION 'cross-subscription progress change';
    END IF;
    IF EXISTS (TABLE before_upgrade EXCEPT SELECT subscription_id,config_generation,desired_state
        FROM model_launch WHERE publication_path='journaled') THEN
        RAISE EXCEPTION 'changed existing launch configuration';
    END IF;
END $$;
ROLLBACK;
