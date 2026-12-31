#!/usr/bin/env python3
"""Check bounded snapshot source schema and input measurement on PostgreSQL."""
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]


def exercise(connection):
    migration = (ROOT / 'migrations/0036_native_ownership.sql').read_text()
    start = migration.index('CREATE FUNCTION lake_replication.native_publication_tables(')
    end = migration.index('CREATE FUNCTION lake_replication.guard_native_publication()', start)
    function = (ROOT / 'extensions/lake_replication/native-preflight.sql').read_text()
    snapshot = (ROOT / 'extensions/lake_replication/native-snapshot.sql').read_text()
    descriptor = snapshot[snapshot.index('CREATE FUNCTION lake_replication.native_snapshot_source_definition('):
                          snapshot.index('CREATE FUNCTION lake_replication.admit_native_snapshot_keepers(')]
    setup = """
        BEGIN;
        CREATE SCHEMA lake_replication;
        DO $$ BEGIN
            IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='lake_replication_admin') THEN
                CREATE ROLE lake_replication_admin;
            END IF;
        END $$;
        GRANT USAGE ON SCHEMA lake_replication TO lake_replication_admin;
        CREATE ROLE preflight_outsider;
        GRANT USAGE ON SCHEMA lake_replication TO preflight_outsider;
        CREATE TABLE public."weird source" ("key" bigint PRIMARY KEY,note text);
        CREATE TABLE public.b (id bigint PRIMARY KEY);
        CREATE PUBLICATION fixture_pub FOR TABLE public."weird source",public.b;
        CREATE PUBLICATION filtered_pub FOR TABLE public.b WHERE (id>1);
        CREATE SCHEMA other_source;
        CREATE DOMAIN public.amount AS numeric(12,2);
        CREATE TABLE public.unsupported (
            id bigint GENERATED ALWAYS AS IDENTITY,
            "next id" bigint GENERATED ALWAYS AS (id+1) STORED,
            note text COLLATE "C",
            tags text[],
            dimensional public.amount,
            unbounded numeric,
            wide numeric(39,5),
            negative_scale numeric(12,-2),
            fractional numeric(12,13),
            exact numeric(38,38),
            discarded integer[][]
        );
        ALTER TABLE public.unsupported DROP COLUMN discarded;
        CREATE TABLE other_source.b (id integer);
        CREATE UNIQUE INDEX b_identity ON other_source.b (id);
        ALTER TABLE other_source.b ALTER COLUMN id SET NOT NULL;
        ALTER TABLE other_source.b REPLICA IDENTITY USING INDEX b_identity;
        CREATE TABLE public.parent_table (id integer PRIMARY KEY);
        CREATE TABLE public.child_table () INHERITS (public.parent_table);
        ALTER TABLE public.child_table REPLICA IDENTITY FULL;
        CREATE TABLE public.empty_table ();
        ALTER TABLE public.empty_table REPLICA IDENTITY FULL;
        CREATE TABLE public.partitioned_table (id integer PRIMARY KEY) PARTITION BY RANGE (id);
        CREATE TABLE lake_replication.reserved_source (id integer PRIMARY KEY);
        CREATE PUBLICATION schema_pub FOR TABLE public.unsupported, public.b, other_source.b,
            ONLY public.parent_table, public.child_table, public.empty_table, public.partitioned_table,
            lake_replication.reserved_source;
        INSERT INTO public."weird source" VALUES (1,NULL),(2,repeat('x',4096));
        INSERT INTO public.b VALUES (3);
        CREATE TABLE public.keeper_source (id integer PRIMARY KEY, t text, s boolean);
        CREATE TABLE public.keeper_empty (id smallint PRIMARY KEY);
        CREATE PUBLICATION keeper_pub FOR TABLE public.keeper_source,public.keeper_empty;
        CREATE TABLE public.other_type (id bigint PRIMARY KEY, stamp date);
        CREATE PUBLICATION other_pub FOR TABLE public.other_type;
        INSERT INTO public.keeper_source VALUES (1,'café',true),(2,NULL,NULL);
    """
    checks = """
        SET ROLE preflight_outsider;
        DO $$ BEGIN
            BEGIN
                PERFORM lake_replication.measure_native_keeper_input('keeper_pub');
                RAISE EXCEPTION 'keeper measurement should require the admin role';
            EXCEPTION WHEN insufficient_privilege THEN NULL;
            END;
        END $$;
        DO $$ BEGIN
            BEGIN
                PERFORM lake_replication.inspect_native_snapshot_schema('fixture_pub');
                RAISE EXCEPTION 'schema inspection should require the admin role';
            EXCEPTION WHEN insufficient_privilege THEN NULL;
            END;
        END $$;
        RESET ROLE;
        SET ROLE lake_replication_admin;
        DO $$ BEGIN
            IF (SELECT count(*) FROM lake_replication.inspect_native_snapshot_schema('fixture_pub')
                WHERE table_issues=ARRAY[]::text[] AND column_issues='{}'::jsonb)<>2 THEN
                RAISE EXCEPTION 'ordinary source schema flagged';
            END IF;
            BEGIN
                PERFORM lake_replication.inspect_native_snapshot_schema('filtered_pub');
                RAISE EXCEPTION 'schema inspection accepted a filtered publication';
            EXCEPTION WHEN invalid_parameter_value THEN NULL;
            END;
            BEGIN
                PERFORM lake_replication.measure_native_keeper_input('keeper_pub');
                RAISE EXCEPTION 'keeper measurement should require source SELECT';
            EXCEPTION WHEN insufficient_privilege THEN NULL;
            END;
            BEGIN
                PERFORM lake_replication.measure_native_snapshot('fixture_pub');
                RAISE EXCEPTION 'measurement should require source SELECT';
            EXCEPTION WHEN insufficient_privilege THEN NULL;
            END;
        END $$;
        DO $$
        DECLARE
            result record;
            expected_count integer;
        BEGIN
            SELECT * INTO STRICT result FROM lake_replication.inspect_native_snapshot_schema('schema_pub')
            WHERE source_schema='public' AND source_table='unsupported';
            IF result.table_issues<>ARRAY['unsupported_replica_identity'] OR result.column_issues<>'{
                "id":["identity_column"], "next id":["generated_column"], "note":["nondefault_collation"],
                "tags":["unsupported_type"], "dimensional":["unsupported_type"],
                "unbounded":["unsupported_numeric_typmod"], "wide":["unsupported_numeric_typmod"],
                "negative_scale":["unsupported_numeric_typmod"], "fractional":["unsupported_numeric_typmod"]
            }'::jsonb THEN
                RAISE EXCEPTION 'incorrect unsupported source schema: %',result;
            END IF;
            SELECT count(*) INTO expected_count FROM lake_replication.inspect_native_snapshot_schema('schema_pub')
            WHERE (source_table='b' AND table_issues=ARRAY['duplicate_mirror_name'])
               OR (source_table IN ('parent_table','child_table') AND table_issues=ARRAY['inheritance'])
               OR (source_table='empty_table' AND table_issues=ARRAY['empty_row_type'])
               OR (source_table='partitioned_table' AND table_issues=ARRAY['non_ordinary_table'])
               OR (source_table='reserved_source' AND table_issues=ARRAY['reserved_source_schema']);
            IF expected_count<>7 THEN RAISE EXCEPTION 'missed source table schema issues'; END IF;
        END $$;
        RESET ROLE;
        GRANT SELECT ON public."weird source",public.b TO lake_replication_admin;
        SET ROLE lake_replication_admin;
        DO $$
        DECLARE
            result record;
            expected bigint;
        BEGIN
            SELECT (SELECT sum(pg_column_size(to_jsonb(t))) FROM public."weird source" t) +
                   (SELECT sum(pg_column_size(to_jsonb(t))) FROM public.b t) INTO expected;
            SELECT * INTO STRICT result FROM lake_replication.measure_native_snapshot('fixture_pub',3,expected);
            IF result.table_count<>2 OR result.measured_rows<>3 OR result.measured_input_bytes<>expected
               OR result.input_status<>'within_limits'
               OR result.estimated_copy_bytes<>pg_table_size('public."weird source"')+pg_table_size('public.b') THEN
                RAISE EXCEPTION 'incorrect exact limit measurement: %',result;
            END IF;
            SELECT * INTO STRICT result FROM lake_replication.measure_native_snapshot('fixture_pub',1);
            IF result.measured_rows<>2 OR result.input_status<>'row_limit' THEN
                RAISE EXCEPTION 'incorrect row cutoff: %',result;
            END IF;
            SELECT * INTO STRICT result FROM lake_replication.measure_native_snapshot('fixture_pub',3,expected-1);
            IF result.input_status<>'byte_limit' THEN RAISE EXCEPTION 'missed aggregate byte limit'; END IF;
            BEGIN
                PERFORM lake_replication.measure_native_snapshot('filtered_pub');
                RAISE EXCEPTION 'filtered publication accepted';
            EXCEPTION WHEN invalid_parameter_value THEN NULL;
            END;
            BEGIN
                PERFORM lake_replication.measure_native_snapshot('fixture_pub',100001);
                RAISE EXCEPTION 'unbounded measurement accepted';
            EXCEPTION WHEN invalid_parameter_value THEN NULL;
            END;
        END $$;
        RESET ROLE;
        GRANT SELECT ON public.keeper_source,public.keeper_empty TO lake_replication_admin;
        SET ROLE lake_replication_admin;
        DO $$
        DECLARE
            expected bigint;
            result record;
        BEGIN
            SELECT octet_length(jsonb_agg(k ORDER BY id)::text)+2 INTO expected FROM public.keeper_source k;
            SELECT * INTO STRICT result FROM lake_replication.measure_native_keeper_input('keeper_pub',2,expected);
            IF (result.table_count,result.measured_rows,result.measured_input_bytes,result.input_status,
                result.blocking_source) IS DISTINCT FROM (2,2::bigint,expected,'within_limits'::text,NULL::oid) THEN
                RAISE EXCEPTION 'wrong keeper framing: %',result;
            END IF;
            SELECT * INTO STRICT result FROM lake_replication.measure_native_keeper_input('keeper_pub',2,expected-1);
            IF result.input_status<>'byte_limit' OR result.blocking_source<>'public.keeper_empty'::regclass THEN
                RAISE EXCEPTION 'missing empty terminal page: %',result;
            END IF;
            IF (SELECT input_status FROM lake_replication.measure_native_keeper_input('keeper_pub',1))<>'row_limit'
               OR (SELECT input_status FROM lake_replication.measure_native_keeper_input('other_pub'))<>'unsupported_schema'
               OR (SELECT input_status FROM lake_replication.measure_native_keeper_input('schema_pub'))<>'unsupported_schema' THEN
                RAISE EXCEPTION 'incorrect keeper cutoff or schema';
            END IF;
            BEGIN
                PERFORM lake_replication.measure_native_keeper_input('keeper_pub',250001);
                RAISE EXCEPTION 'keeper limit accepted';
            EXCEPTION WHEN invalid_parameter_value THEN NULL;
            END;
        END $$;
        RESET ROLE;
        UPDATE public.keeper_source SET t=repeat('x',1048576) WHERE id=1;
        DO $$ BEGIN
            IF (SELECT input_status FROM lake_replication.measure_native_keeper_input('keeper_pub'))<>'page_limit' THEN
                RAISE EXCEPTION 'oversized row accepted';
            END IF;
        END $$;
        ALTER TABLE public.b REPLICA IDENTITY NOTHING;
        ALTER TABLE public.b ENABLE ROW LEVEL SECURITY;
        DO $$ BEGIN
            IF (SELECT table_issues FROM lake_replication.inspect_native_snapshot_schema('fixture_pub')
                WHERE source_schema='public' AND source_table='b')
                IS DISTINCT FROM ARRAY['row_security','unsupported_replica_identity'] THEN
                RAISE EXCEPTION 'schema inspection missed changed source guards';
            END IF;
            BEGIN
                PERFORM lake_replication.measure_native_snapshot('fixture_pub');
                RAISE EXCEPTION 'RLS table accepted';
            EXCEPTION WHEN invalid_parameter_value THEN NULL;
            END;
        END $$;
        ROLLBACK;
    """
    subprocess.run(['psql', '-Xq', '-v', 'ON_ERROR_STOP=1', '--dbname', connection],
                   input='\n'.join((setup, migration[start:end], descriptor, function, checks)), check=True, text=True)
    print('Native snapshot schema, measurement limits and access checks passed')


if __name__ == '__main__':
    exercise(sys.argv[1])
