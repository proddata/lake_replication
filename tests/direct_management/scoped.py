"""Install independent ordinary direct streams inside one disposable database."""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
IDENTIFIER = re.compile(r'[a-z_][a-z0-9_]{0,62}', re.ASCII)


def _identifier(value):
    if not IDENTIFIER.fullmatch(value):
        raise ValueError(f'invalid fixture identifier {value!r}')
    return '"' + value + '"'


def _relation(value):
    parts = value.split('.')
    if len(parts) not in (1, 2):
        raise ValueError(f'invalid fixture relation {value!r}')
    return '.'.join(_identifier(part) for part in parts)


def _body(path):
    lines = (ROOT / path).read_text().splitlines()
    begin = lines.index('BEGIN;')
    if lines[-1] != 'COMMIT;':
        raise ValueError(f'unexpected transaction boundary in {path}')
    return chr(10).join(lines[begin + 1:-1])


def install_stream(probe, schema, source, target, slot, publication):
    """Register an empty, already provisioned stream with isolated worker grants.

    The fixture owns the schemas, roles and source/target tables. Registration is
    atomic, including a database-local reservation of the target OID and slot.
    Slot creation and release are controller operations outside this transaction.
    """
    scope = _identifier(schema)
    if schema == 'direct_fixture' or not all(IDENTIFIER.fullmatch(schema + suffix)
            for suffix in ('_sink_1', '_sink_3', '_source', '_unbound')):
        raise ValueError('invalid fixture scope')
    source = _relation(source)
    target = _relation(target)
    _identifier(slot)
    _identifier(publication)
    roles = {
        'direct_sink_1': schema + '_sink_1',
        'direct_sink_3': schema + '_sink_3',
        'direct_source': schema + '_source',
        'direct_unbound': schema + '_unbound',
    }
    substitutions = {'lake_direct': scope, **roles}
    pattern = re.compile(r'\b(' + '|'.join(substitutions) + r')\b')

    def rewrite(path):
        return pattern.sub(lambda match: substitutions[match[0]], _body(path))

    return probe.sql(f"""BEGIN;
        CREATE SCHEMA IF NOT EXISTS direct_fixture;
        REVOKE ALL ON SCHEMA direct_fixture FROM PUBLIC;
        CREATE TABLE IF NOT EXISTS direct_fixture.claim (
            scope name PRIMARY KEY,
            target regclass UNIQUE NOT NULL,
            slot name UNIQUE NOT NULL
        );
        INSERT INTO direct_fixture.claim VALUES ('{schema}', '{target}', '{slot}');
        {rewrite('experiments/wal_direct/install.sql')}
        INSERT INTO {scope}.stream(id,slot_name,publication,system_identifier,database_oid,timeline,published_lsn)
        SELECT 1,slot_name,'{publication}',(pg_control_system()).system_identifier::text,
               (SELECT oid FROM pg_database WHERE datname=current_database()),
               (pg_control_checkpoint()).timeline_id,confirmed_flush_lsn
        FROM pg_replication_slots
        WHERE slot_name='{slot}' AND plugin='pgoutput' AND database=current_database()
            AND NOT active AND invalidation_reason IS NULL;
        DO $$ BEGIN
            IF NOT EXISTS (SELECT FROM {scope}.stream) THEN
                RAISE EXCEPTION 'fixture slot missing or ineligible';
            END IF;
        END $$;
        INSERT INTO {scope}.mapping SELECT '{source}'::regclass, '{target}'::regclass,
            {scope}.descriptor('{source}'), {scope}.shape('{source}'), {scope}.shape('{target}');
        {rewrite('tests/direct_management/native.sql')}
        {rewrite('tests/direct_management/worker_grants.sql')}
        COMMIT;""")


def drop_stream(probe, schema, generation, *, required=True):
    """Remove a stopped fixture's slot and control state, preserving its mirror.

    The controller must reap the worker before drop. Keep the ownership claim
    until slot removal and control cleanup succeed. A retry after slot removal
    may complete the remaining cleanup.
    """
    scope = _identifier(schema)
    if schema == 'direct_fixture' or type(generation) is not int or generation <= 0:
        raise ValueError('invalid fixture scope or generation')
    return probe.sql(f"""BEGIN;
        SET LOCAL synchronous_commit = on;
        DO $$
        DECLARE claimed_slot name;
        BEGIN
            SELECT slot INTO STRICT claimed_slot FROM direct_fixture.claim
                WHERE scope='{schema}' FOR UPDATE;
            PERFORM FROM {scope}.lifecycle WHERE id=1 AND NOT running
                AND generation={generation} FOR UPDATE;
            IF NOT FOUND THEN
                RAISE EXCEPTION 'drop requires the stopped generation';
            END IF;
            IF EXISTS (SELECT FROM pg_replication_slots WHERE slot_name=claimed_slot) THEN
                PERFORM pg_drop_replication_slot(claimed_slot);
            END IF;
        END $$;
        DROP SCHEMA {scope} CASCADE;
        DELETE FROM direct_fixture.claim WHERE scope='{schema}';
        COMMIT;""", required=required)
