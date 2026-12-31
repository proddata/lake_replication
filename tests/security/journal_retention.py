#!/usr/bin/env python3
"""Check the retention report in a fresh disposable PostgreSQL 18 database."""
import argparse
import csv
import io
from pathlib import Path
import subprocess

SCRIPT = Path(__file__).resolve().parents[2] / 'deploy/install/journal-retention.sql'


def exercise(connection, script):
    psql = ['psql', '-Xq', '-v', 'ON_ERROR_STOP=1', '--dbname', connection]

    def sql(statement):
        return subprocess.run([*psql, '-At'], input=statement, text=True, check=True,
                              stdout=subprocess.PIPE).stdout.strip()

    def report(*args):
        result = subprocess.run([*psql, '--csv', '-c', "SET intervalstyle = 'postgres'", *args, '--file', script],
                                capture_output=True, text=True, check=True)
        assert 'retention-fixture-secret' not in result.stdout, result.stdout
        return {row['subscription_name']: row for row in csv.DictReader(io.StringIO(result.stdout))}

    def counts(row, **expected):
        assert {key: int(row[key]) for key in expected} == expected, row

    sql("""
        SET search_path = pg_catalog, lake_replication, public;
        SET timezone = 'UTC';
        CREATE TABLE public.retention_completed(value text);
        CREATE TABLE public.retention_failed(value text);
        SELECT create_subscription(42, 1, 1, 'retention_history', 'retention_history', ARRAY['fixture']);
        SELECT create_subscription(42, 1, 1, 'retention_pending', 'retention_pending', ARRAY['fixture']);
        SELECT create_subscription(42, 1, 1, 'retention_native', 'retention_native', ARRAY['fixture']);
        INSERT INTO worker_launch_config(
            subscription_id, slot_name, publication_name, source_database, destination_database,
            source_address, destination_address, destination_schema, desired_state, publication_mode
        )
        SELECT subscription_id, 'retention_native', 'fixture', current_database(), current_database(),
               '127.0.0.1:5432', '127.0.0.1:5432', 'public', 'stopped', 'native'
        FROM subscriptions WHERE subscription_name = 'retention_native';

        -- Use heap stand-ins for this SQL accounting fixture. Seed the copy metadata
        -- before exercising the actual cutover and retry routines.
        INSERT INTO relations(subscription_id, remote_relation_id, schema_version, source_namespace,
                              source_relation, replica_identity, columns, state)
        SELECT subscription_id, 42, 1, 'public', 'fixture', 'd', '[{"name":"value"}]', 'copying'
        FROM subscriptions WHERE subscription_name IN ('retention_history', 'retention_pending');
        INSERT INTO initial_copies(
            subscription_id, remote_relation_id, relation_schema_version, destination_relation,
            consistent_lsn, snapshot_name, state, overwrite_destination, rows_copied, started_at
        )
        SELECT subscription_id, 42, 1,
               CASE subscription_name WHEN 'retention_history' THEN 'public.retention_completed'::regclass
                    ELSE 'public.retention_failed'::regclass END,
               '0/10', 'retention-fixture-secret', 'copying', false, 1, now() - interval '3 day'
        FROM relations JOIN subscriptions USING (subscription_id);
        INSERT INTO initial_copy_rows
        SELECT subscription_id, 42, 1, 0, '{"value":"retention-fixture-secret legacy"}'
        FROM initial_copies;
        SELECT append_initial_copy_rows(subscription_id, 42, 1,
                   CASE subscription_name WHEN 'retention_history' THEN 1 ELSE 9223372036854775806 END,
                   '[{"value":"retention-fixture-secret chunk"},{"value":"retention-fixture-secret chunk"}]')
        FROM initial_copies JOIN subscriptions USING (subscription_id);
        SELECT finish_initial_copy(subscription_id, 42, 1, 3)
        FROM subscriptions WHERE subscription_name = 'retention_history';
        SELECT fail_initial_copy(subscription_id, 42, 1, 'retention-fixture-secret failure')
        FROM subscriptions WHERE subscription_name = 'retention_pending';

        SELECT subscription_id AS history_id FROM subscriptions WHERE subscription_name = 'retention_history' \\gset
        SELECT stage_transaction(:history_id, xid, lsn, lsn, lsn, now(),
            '[{"operation":"insert","remote_relation_id":42,"relation_schema_version":1,
                "new_tuple":{"value":"retention-fixture-secret journal"}}]')
        FROM (VALUES (1,'0/18'::pg_lsn), (2,'0/20'), (3,'0/30'), (4,'0/40'), (5,'0/50'), (6,'0/60')) AS tx(xid, lsn)
        ORDER BY xid;
        SELECT finish_batch(prepare_batch(:history_id, 'old_acked_first', '0/18', '0/18'));
        SELECT finish_batch(prepare_batch(:history_id, 'old_acked_second', '0/20', '0/20'));
        SELECT finish_batch(prepare_batch(:history_id, 'recent_acked', '0/30', '0/30'));
        SELECT finish_batch(prepare_batch(:history_id, 'old_unacked', '0/40', '0/40'));
        SELECT prepare_batch(:history_id, 'publishing', '0/60', '0/60');
        SELECT mark_acknowledged(:history_id, '0/30');
        UPDATE transactions SET published_at = now() - interval '3 day' WHERE end_lsn IN ('0/18', '0/20', '0/40');
        UPDATE batches SET published_at = now() - interval '3 day' WHERE last_end_lsn IN ('0/18', '0/20', '0/40');
        UPDATE transactions SET staged_at = now() - interval '4 day' WHERE end_lsn IN ('0/50', '0/60');
        SELECT begin_stream(:history_id, 7, '0/70');
        SELECT append_stream_segment(:history_id, 7, '[{"value":"retention-fixture-secret stream"}]');
        UPDATE streamed_transactions SET started_at = now() - interval '2 day' WHERE xid = 7;
    """)

    rows = report()
    assert set(rows) == {'retention_history', 'retention_pending'}, rows
    history = rows['retention_history']
    pending = rows['retention_pending']
    counts(history, staged_transactions=1, publishing_transactions=1, published_transactions=4,
           published_eligible_transactions=2, retained_journal_changes=6, retained_journal_batches=5,
           completed_copy_tables=1, completed_copy_rows=3, pending_copy_rows=0, incomplete_streams=1,
           retained_stream_changes=1)
    counts(pending, failed_copy_tables=1, pending_copy_rows=3, completed_copy_rows=0,
           incomplete_streams=0, retained_stream_changes=0)
    assert history['safe_cleanup_lsn'] == '0/30' and history['cleanup_enabled'] == 't', history
    assert history['oldest_unpublished_age'].startswith('4 days'), history
    assert history['oldest_published_age'].startswith('3 days'), history
    assert history['oldest_incomplete_stream_age'].startswith('2 days'), history
    assert history['oldest_completed_copy_age'] and not history['oldest_pending_copy_age'], history
    assert pending['oldest_pending_copy_age'].startswith('3 days'), pending
    assert not pending['oldest_completed_copy_age'] and not pending['oldest_incomplete_stream_age'], pending
    assert report('-v', f"subscription_id={pending['subscription_id']}").keys() == {'retention_pending'}

    denied = subprocess.run(
        [*psql, '-c', 'SET SESSION AUTHORIZATION lake_replication_admin', '--file', script],
        capture_output=True, text=True,
    )
    assert denied.returncode == 3 and 'permission denied' in denied.stderr, denied
    assert 'retention-fixture-secret' not in denied.stdout and 'retention-fixture-secret' not in denied.stderr

    history_id = int(history['subscription_id'])
    pending_id = int(pending['subscription_id'])
    maintenance = f"""
        SELECT did_run, transactions_deleted, changes_deleted, batches_deleted
          FROM lake_replication.run_journal_maintenance({history_id}, true)
    """
    sql(f"SELECT lake_replication.configure_journal_maintenance({history_id}, false, '1 day', '5 min', 1)")
    assert sql(maintenance) == 'f|0|0|0'
    counts(report()['retention_history'], published_transactions=4, published_eligible_transactions=0)
    sql(f"SELECT lake_replication.configure_journal_maintenance({history_id}, true, '1 day', '5 min', 1)")
    assert sql(maintenance) == 't|1|1|1'
    counts(report()['retention_history'], published_transactions=3, published_eligible_transactions=1)
    assert sql(maintenance) == 't|1|1|1'
    history = report()['retention_history']
    counts(history, staged_transactions=1, publishing_transactions=1, published_transactions=2,
           published_eligible_transactions=0, retained_journal_changes=4, retained_journal_batches=3,
           completed_copy_rows=3, incomplete_streams=1, retained_stream_changes=1)
    assert history['last_cleanup_completed_at'], history
    assert sql("SELECT count(*) FROM public.retention_completed") == '3'

    assert sql(f"""
        SELECT lake_replication.reset_incomplete_initial_sync({pending_id});
        SELECT lake_replication.abort_stream({history_id}, 7);
    """) == '1\n1'
    rows = report()
    counts(rows['retention_pending'], failed_copy_tables=0, pending_copy_rows=0)
    counts(rows['retention_history'], incomplete_streams=0, retained_stream_changes=0, completed_copy_rows=3)
    print('Journal retention report, access boundary, bounded cleanup, copy reset and stream abort passed.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('connection', help='installer connection to a fresh database with lake_replication installed')
    parser.add_argument('--script', type=Path, default=SCRIPT, help='path to the packaged retention script')
    args = parser.parse_args()
    exercise(args.connection, args.script)
