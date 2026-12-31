-- Build a stopped beta.4 subscription through the development SQL interfaces.
-- The source heap is quiescent from slot creation through copy completion.
CREATE EXTENSION lake_replication VERSION '0.1.0-beta.4';
CREATE ROLE upgrade_source LOGIN REPLICATION;
CREATE ROLE upgrade_worker LOGIN;
CREATE ROLE upgrade_reader LOGIN;
CREATE SCHEMA upgrade_mirror;
CREATE TABLE public.upgrade_items(id bigint PRIMARY KEY, note text NOT NULL);
INSERT INTO public.upgrade_items VALUES (1, 'before upgrade'), (2, 'delete during stop');
CREATE PUBLICATION upgrade_pub FOR TABLE public.upgrade_items;
GRANT SELECT ON public.upgrade_items TO upgrade_source;

SELECT lsn AS consistent_lsn FROM pg_create_logical_replication_slot('upgrade_sub', 'pgoutput') \gset
SELECT lake_replication.create_subscription(
    (pg_control_system()).system_identifier,
    (SELECT oid FROM pg_database WHERE datname = current_database()),
    (pg_control_checkpoint()).timeline_id,
    'upgrade_sub', 'upgrade_sub', ARRAY['upgrade_pub']
) AS subscription_id \gset
INSERT INTO lake_replication.worker_launch_config
    (subscription_id, slot_name, publication_name, source_database, destination_database,
     source_address, destination_address, destination_schema, credential_file,
     create_slot, desired_state, origin_system_identifier, origin_database_oid)
VALUES (:subscription_id, 'upgrade_sub', 'upgrade_pub', current_database(), current_database(),
        '127.0.0.1:5432', '127.0.0.1:5432', 'upgrade_mirror', '/tmp/iceberg-upgrade.env',
        false, 'stopped', (pg_control_system()).system_identifier,
        (SELECT oid FROM pg_database WHERE datname = current_database()));
INSERT INTO lake_replication.pending_cleanup(subscription_id, source_slot_name)
VALUES (:subscription_id, 'upgrade_sub');
INSERT INTO lake_replication.source_connections(subscription_id, conninfo, source_user)
VALUES (:subscription_id, 'host=127.0.0.1 port=5432 dbname=capture user=upgrade_source sslmode=disable',
        'upgrade_source');

SELECT 'public.upgrade_items'::regclass::oid AS source_oid \gset
SELECT lake_replication.register_relation(
    :subscription_id, :source_oid, 'public', 'upgrade_items', 'd',
    '[{"flags":1,"name":"id","type_oid":20,"type_modifier":-1},
      {"flags":0,"name":"note","type_oid":25,"type_modifier":-1}]'
) AS schema_version \gset
SELECT lake_replication.register_type_contract(
    :subscription_id, :source_oid, :schema_version, 1,
    '[{"name":"id","source_type":"bigint","not_null":true,"generated":false},
      {"name":"note","source_type":"text","not_null":true,"generated":false}]'
);
SELECT lake_replication.ensure_iceberg_destination(
    :subscription_id, :source_oid, :schema_version, 'upgrade_mirror', 'upgrade_items', true);
SELECT lake_replication.begin_initial_copy(
    :subscription_id, :source_oid, :schema_version, 'upgrade_mirror.upgrade_items',
    :'consistent_lsn', 'quiescent-upgrade-fixture', false);
SELECT lake_replication.append_initial_copy_rows(
    :subscription_id, :source_oid, :schema_version, 0,
    (SELECT jsonb_agg(to_jsonb(i) ORDER BY id) FROM public.upgrade_items i)
);
SELECT lake_replication.finish_initial_sync_group(:subscription_id, 1);

GRANT USAGE ON SCHEMA upgrade_mirror, lake_replication TO upgrade_reader;
GRANT SELECT ON upgrade_mirror.upgrade_items TO upgrade_reader;
GRANT SELECT (published_lsn) ON lake_replication.checkpoints TO upgrade_reader;
