"""Guarded overlay for the private publication SQL."""
import hashlib

INSTALL_SHA256 = '20e286401d8bc603dc2198237f24cfe9a9dd93134658a29d723e24a6707b4a1f'


def publication_sql(source):
    if hashlib.sha256(source).hexdigest() != INSTALL_SHA256:
        raise ValueError('review the changed direct SQL before raising the batch limit')
    sql = source.decode()
    start = sql.index('CREATE FUNCTION lake_direct.publish(')
    end = sql.index('CREATE FUNCTION lake_direct.finish_large(', start)
    return (sql[start:end].replace('CREATE FUNCTION', 'CREATE OR REPLACE FUNCTION', 1)
            .replace('p_transactions NOT BETWEEN 1 AND 32', 'p_transactions NOT BETWEEN 1 AND 128'))
