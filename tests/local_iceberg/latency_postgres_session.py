"""Persistent host client for one simple-query request to a local PostgreSQL fixture."""
import importlib
import re


def loopback_port(address):
    match = re.fullmatch(r'127\.0\.0\.1:([0-9]{1,5})', address.strip())
    if not match or not 1 <= int(match[1]) <= 65535:
        raise RuntimeError(f'expected one loopback PostgreSQL port, got {address!r}')
    return int(match[1])


class HostPostgresSession:
    def __init__(self, port):
        driver = importlib.import_module('psycopg')
        self.connection = driver.connect(
            host='127.0.0.1', hostaddr='127.0.0.1', port=port, dbname='capture', user='postgres',
            sslmode='disable', gssencmode='disable', connect_timeout=5, autocommit=True,
            options='-c statement_timeout=30000', cursor_factory=driver.ClientCursor)
        self.identity = {'driver': 'psycopg', 'version': driver.__version__,
                         'libpq_version': driver.pq.version()}

    def query(self, statement):
        with self.connection.cursor() as cursor:
            cursor.execute(statement, prepare=False)
            rows = []
            while True:
                if cursor.description is not None:
                    rows.extend('|'.join(str(value) for value in row) for row in cursor.fetchall())
                if not cursor.nextset():
                    return rows

    def close(self):
        self.connection.close()
