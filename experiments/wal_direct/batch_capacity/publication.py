"""Guarded overlay for the private publication SQL."""
import hashlib

INSTALL_SHA256 = '4688aaed37414ebfc51f5f4f1e61bfaef529a726eeab2e30fa066c71a8391860'


def publication_sql(source):
    if hashlib.sha256(source).hexdigest() != INSTALL_SHA256:
        raise ValueError('review the changed direct SQL before raising the batch limit')
    sql = source.decode()
    start = sql.index('CREATE FUNCTION lake_direct.publish(')
    end = sql.index('CREATE FUNCTION lake_direct.finish_large(', start)
    return (sql[start:end].replace('CREATE FUNCTION', 'CREATE OR REPLACE FUNCTION', 1)
            .replace('p_transactions NOT BETWEEN 1 AND 32', 'p_transactions NOT BETWEEN 1 AND 128'))
