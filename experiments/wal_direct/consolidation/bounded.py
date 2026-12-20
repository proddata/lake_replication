"""Private overlay narrowing only the mirror side of initial-state validation."""
import hashlib

FOLD_SHA256 = '75d0b98e1e9d1b6c96746fd13564f996d95c1b70242daa20bb0c6595b7d0eb92'


def bounded_sql(source):
    if hashlib.sha256(source).hexdigest() != FOLD_SHA256:
        raise ValueError('review changed fold function before restricting mirror reads')
    # Bounds include canceled keys. Keep the left join and its exact count
    # test, including missing keys and multiple matching mirror rows.
    return (source.decode().replace('CREATE FUNCTION', 'CREATE OR REPLACE FUNCTION', 1)
            .replace('    mismatch boolean;', '    mismatch boolean;\n    lo bigint;\n    hi bigint;')
            .replace('        EXECUTE format($guard$', '''        SELECT min(g.id), max(g.id) INTO lo, hi
        FROM jsonb_to_recordset(required_counts) AS g(rel bigint, id bigint)
        WHERE g.rel = target.rel;
        CONTINUE WHEN lo IS NULL;
        EXECUTE format($guard$''')
            .replace('LEFT JOIN %s AS mirror', '''LEFT JOIN (SELECT id FROM %s
                           WHERE id BETWEEN %L::bigint AND %L::bigint) AS mirror''')
            .replace('target.destination_relation) INTO mismatch',
                     'target.destination_relation, lo, hi) INTO mismatch'))
