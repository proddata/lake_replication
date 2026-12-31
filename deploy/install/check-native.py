#!/usr/bin/env python3
"""Sample managed direct publication and WAL pressure once using libpq environment settings."""
import argparse
import json
import subprocess
import sys

# Return only operator diagnostics. Raw server errors can contain source data.
# The spill projection accepts status views from before spill sampling was added.
QUERY = """
BEGIN READ ONLY;
SET LOCAL search_path = pg_catalog;
{probe}SELECT json_build_object(
    'sampled_at', statement_timestamp(),
    'database', current_database(),
    'primary', NOT pg_is_in_recovery(),
    'wal', (SELECT row_to_json(w) FROM (
        SELECT current_lsn, native_registrations, oldest_cluster_slot, cluster_retained_wal_bytes,
               min_cluster_safe_wal_size, stopped_native_slots, unknown_native_slots,
               unknown_cluster_slots, pressure_state, recovery_action
        FROM lake_replication.native_wal_pressure
    ) w),
    'filesystems', (SELECT json_agg(f ORDER BY filesystem)
        FROM lake_replication.native_filesystem_pressure f),
{diagnostics}    'subscriptions', (SELECT coalesce(json_agg(s ORDER BY subscription_name), '[]'::json) FROM (
        SELECT subscription_name, running, service_state, slot_name, slot_health, slot_active,
               wal_status, restart_lsn,
               published_lsn, replay_floor, confirmed_flush_lsn, retained_wal_bytes,
               snapshot_keeper_state, snapshot_keeper_age_seconds, snapshot_cleanup_waiting,
               pressure_state, recovery_action, spill.*
        FROM lake_replication.native_subscription_status st
        CROSS JOIN LATERAL jsonb_to_record(to_jsonb(st)) AS spill(
            streaming_enabled boolean, spill_sample_state text, spill_sample_at timestamptz,
            spill_device numeric, spill_charged_bytes numeric, spill_abandoned_bytes numeric,
            spill_reservations numeric, spill_filesystem_charged_bytes numeric,
            spill_filesystem_abandoned_bytes numeric, spill_filesystem_limit_bytes numeric,
            spill_subscription_limit_bytes numeric, spill_available_bytes numeric,
            spill_available_inodes numeric, spill_min_free_bytes numeric, spill_extent_bytes numeric)
    ) s)
);
COMMIT;
"""
EXIT = {'ok': 0, 'warning': 1, 'critical': 2, 'unknown': 3}
KEEPER_ACTIONS = {
    'admitted': 'snapshot keeper is preparing the export',
    'copying': 'snapshot keeper is holding the export for the copy',
    'cleanup_waiting': 'snapshot keeper cleanup is pending',
    'dispatch_pending': 'snapshot handoff verification is pending',
}
SPILL_COUNTERS = (
    'device', 'charged_bytes', 'abandoned_bytes', 'reservations', 'filesystem_charged_bytes',
    'filesystem_abandoned_bytes', 'filesystem_limit_bytes', 'subscription_limit_bytes',
    'available_bytes', 'available_inodes', 'min_free_bytes', 'extent_bytes',
)


# Optional because inspecting every mapping can be expensive on a busy database.
SCHEMA = """
    'schema', (SELECT coalesce(json_agg(d), '[]'::json) FROM (
        SELECT s.subscription_name, m.source_oid, m.target_oid, m.status, m.issues
        FROM lake_replication.native_subscription_status s
        CROSS JOIN LATERAL lake_replication.native_schema_status(s.subscription_id) m
        ORDER BY s.subscription_name, m.source_oid
    ) d),
"""

# Load pg_lake's real GUC before reading it in a fresh backend. A custom GUC
# placeholder can exist before the module loads. \gset keeps probe output out of JSON.
READER_RETENTION_PROBE = r"""SELECT to_regprocedure('lake_iceberg.table_size(regclass)') IS NOT NULL AS reader_probe_available
\gset
\if :reader_probe_available
SELECT lake_iceberg.table_size('pg_catalog.pg_class'::regclass) AS reader_probe_size
\gset
\endif
"""
READER_RETENTION = """
    'reader_retention', (SELECT json_build_object('orphan_retention_seconds',
        CASE WHEN pg_input_is_valid(retention, 'interval') THEN extract(epoch FROM retention::interval) END)
        FROM (SELECT CASE WHEN :'reader_probe_available'::boolean THEN
            current_setting('pg_lake_engine.orphaned_file_retention_period', true) END) AS policy(retention)),
"""


# Restricted sessions expose the login and database but can hide state and
# xact_start. Count those sessions separately from idle connections.
READER_ACTIVITY = """
    'reader_activity', (SELECT json_build_object(
        'login', r.rolname,
        'unobservable_sessions', count(a.pid) FILTER (WHERE a.state IS NULL OR a.state = 'disabled'),
        'open_transactions', count(a.xact_start),
        'oldest_seconds', extract(epoch FROM statement_timestamp() - min(a.xact_start)))
        FROM pg_roles r LEFT JOIN pg_stat_activity a ON a.usesysid = r.oid
            AND a.datname = current_database() AND a.pid <> pg_backend_pid()
            AND (a.backend_type IS NULL OR a.backend_type = 'client backend')
        WHERE r.rolname::text = :'reader_login' AND r.rolcanlogin
        GROUP BY r.rolname),
"""


def sample(timeout, check_schema=False, *, check_reader_retention=False, reader_login=None):
    query = QUERY.format(
        probe=READER_RETENTION_PROBE if check_reader_retention else '',
        diagnostics=((SCHEMA if check_schema else '') + (READER_RETENTION if check_reader_retention else '')
                     + (READER_ACTIVITY if reader_login else '')),
    )
    command = ['psql', '-XAtqw', '-v', 'ON_ERROR_STOP=1']
    if reader_login:
        command.extend(['-v', 'reader_login=' + reader_login])
    result = subprocess.run(command,
                            input=query, text=True, capture_output=True, timeout=timeout, check=True)
    return json.loads(result.stdout)


def assess_spill(sub, issue):
    if sub.get('streaming_enabled') is not True:
        return
    name = sub['subscription_name']
    state = sub.get('spill_sample_state')
    if state == 'stale':
        issue('unknown', name, 'spill sample is stale')
        return
    if state != 'current' or sub.get('spill_sample_at') is None:
        issue('unknown', name, 'spill sample is unavailable')
        return

    counters = {key: sub.get('spill_' + key) for key in SPILL_COUNTERS}
    if any(value is None for value in counters.values()):
        issue('unknown', name, 'spill sample counters are incomplete')

    if any((counters[key] or 0) > 0 for key in ('abandoned_bytes', 'filesystem_abandoned_bytes')):
        issue('warning', name, 'abandoned spill claims remain charged')
    for scope, charge_key, limit_key in (
        ('subscription', 'charged_bytes', 'subscription_limit_bytes'),
        ('filesystem', 'filesystem_charged_bytes', 'filesystem_limit_bytes'),
    ):
        charged, limit = counters[charge_key], counters[limit_key]
        if charged is None or limit is None:
            continue
        if 10 * charged >= 9 * limit:
            issue('warning', name, f'spill {scope} byte limit is at least 90% charged')
        elif counters['extent_bytes'] is not None and limit - charged < counters['extent_bytes']:
            issue('warning', name, f'spill {scope} limit cannot fit another extent')

    available, floor = counters['available_bytes'], counters['min_free_bytes']
    if available is not None and floor is not None and 10 * available <= 11 * floor:
        issue('warning', name, 'spill filesystem free bytes are near or below the floor')
    if counters['available_inodes'] == 0:
        issue('warning', name, 'spill filesystem has no free inodes')


def lsn_value(lsn):
    high, low = lsn.split('/')
    return (int(high, 16) << 32) + int(low, 16)


def native_wal_retention(report, registrations_match, issue):
    """Measure the overlapping WAL range once at the cluster view's WAL position."""
    current_lsn = report['wal'].get('current_lsn')
    current = lsn_value(current_lsn) if report['primary'] and current_lsn is not None else None
    oldest, oldest_lsn = None, None
    limiting, unobserved = [], []
    for sub in sorted(report['subscriptions'], key=lambda row: row['subscription_name']):
        name, slot, health = sub['subscription_name'], sub.get('slot_name'), sub['slot_health']
        restart_lsn = sub.get('restart_lsn')
        restart = lsn_value(restart_lsn) if restart_lsn is not None else None
        identity = dict(subscription_name=name, slot_name=slot)
        if (current is None or restart is None or restart > current or not slot
                or health not in ('ready', 'unreserved')
                or sub.get('wal_status') not in ('reserved', 'extended', 'unreserved')):
            unobserved.append(dict(identity, slot_health=health))
            if report['primary'] and health == 'ready':
                issue('unknown', name, 'registered slot WAL retention could not be measured')
            continue
        if oldest is None or restart < oldest:
            oldest, oldest_lsn = restart, restart_lsn
            limiting = []
        if restart == oldest:
            limiting.append(identity)

    return dict(database=report.get('database'), complete=current is not None and registrations_match
                and not unobserved, oldest_restart_lsn=oldest_lsn,
                retained_wal_bytes=current - oldest if oldest is not None else None,
                limiting_slots=limiting, unobserved_slots=unobserved)


def assess(report, expected=(), wal_budget=None, *, native_wal_warning=None, native_wal_critical=None,
           max_reader_seconds=None, reader_login=None):
    """Evaluate independent risks. Critical conditions outrank missing observations."""
    issues = []

    def issue(level, scope, reason):
        issues.append(dict(level=level, scope=scope, reason=reason))

    def pressure(row, scope, normal):
        state = row['pressure_state']
        if state not in normal:
            level = state if state in ('warning', 'critical') else 'unknown'
            issue(level, scope, row.get('recovery_action') or f'pressure state: {state}')

    if report['primary'] is not True:
        issue('unknown', 'database', 'sample the writable primary')
    wal = report['wal']
    pressure(wal, 'cluster', ('normal', 'no_retention_observed'))
    if wal['unknown_native_slots'] or wal['unknown_cluster_slots']:
        issue('unknown', 'cluster', 'inspect slots with unknown WAL retention')
    safe = wal['min_cluster_safe_wal_size']
    if safe is not None and safe <= 0:
        issue('critical', 'cluster', 'slot safe WAL allowance exhausted')
    elif safe is not None and wal_budget is not None and safe < wal_budget:
        issue('warning', 'cluster', 'slot safe WAL allowance below response budget')

    mounts = report['filesystems']
    if sorted(row['filesystem'] for row in mounts) != ['data', 'wal']:
        issue('unknown', 'filesystems', 'expected both data and WAL observations')
    for row in mounts:
        mount = row['filesystem']
        available = row['available_bytes']
        floor = row['min_free_bytes']
        estimate = row['estimated_snapshot_bytes']
        if available is None or estimate is None:
            issue('unknown', mount, 'free space or reserved snapshot bytes unavailable')
            if available is not None and floor is not None and available <= floor:
                issue('critical', mount, 'available free space at or below the floor')
            continue
        if floor is None:
            issue('warning', mount, 'free-space floor is disabled')
        else:
            pressure(row, mount, ('normal',))
        remaining = available - (floor or 0) - estimate
        row['remaining_bytes'] = remaining
        if remaining <= 0 and row['pressure_state'] != 'critical':
            issue('critical', mount, 'no projected free space above the floor')
        if wal_budget is not None and (mount == 'wal' or row['shared_filesystem'] is True):
            if 0 < remaining < wal_budget:
                issue('warning', mount, 'projected headroom below WAL response budget')
        if row['shared_filesystem'] is None:
            issue('unknown', mount, 'cannot establish WAL mount placement')

    subscriptions = report['subscriptions']
    names = {s['subscription_name'] for s in subscriptions}
    registrations_match = len(names) == wal['native_registrations'] == len(subscriptions)
    if not registrations_match:
        issue('unknown', 'database', 'registration and subscription status counts differ')
    if not subscriptions:
        issue('unknown', 'database', 'no native subscription status available')
    for name in sorted(set(expected) - names):
        issue('critical', name, 'expected subscription is missing')
    for sub in subscriptions:
        name = sub['subscription_name']
        pressure(sub, name, ('normal',))
        assess_spill(sub, issue)
        keeper_state = sub['snapshot_keeper_state']
        if keeper_state in KEEPER_ACTIONS:
            issue('warning', name, KEEPER_ACTIONS[keeper_state])
        elif keeper_state is not None:
            issue('unknown', name, 'snapshot keeper state unavailable')
        if not sub['running']:
            issue('critical' if name in expected else 'warning', name,
                  'subscription stopped, check retained WAL')
            continue
        if sub['service_state'] != 'running' or sub['slot_health'] != 'ready' or not sub['slot_active']:
            issue('warning', name, 'verify worker and logical sender activity')
        if any(sub[key] is None for key in ('published_lsn', 'replay_floor', 'confirmed_flush_lsn')):
            issue('unknown', name, 'bootstrap or feedback position incomplete')

    if 'schema' in report:
        observed = set()
        for mapping in report['schema']:
            name = mapping['subscription_name']
            observed.add(name)
            state = mapping['status']
            if state in ('drift', 'invalid_control', 'nullable_append_candidate'):
                issue('critical', name, 'frozen schema requires operator review: ' + state)
            elif state != 'unchanged':
                issue('unknown', name, 'schema observation: ' + state)
        if observed != names:
            issue('unknown', 'database', 'schema observations do not cover registered subscriptions')

    native_wal = native_wal_retention(report, registrations_match, issue)
    retained = native_wal['retained_wal_bytes']
    if native_wal_warning is not None or native_wal_critical is not None:
        native_wal.update(warning_bytes=native_wal_warning, critical_bytes=native_wal_critical)
        if not native_wal['complete'] or retained is None:
            issue('unknown', 'native_wal', 'retention measurement incomplete, verify registered slots on the primary')
        if retained is not None:
            if native_wal_critical is not None and retained >= native_wal_critical:
                issue('critical', 'native_wal', 'retained WAL reached the critical threshold, '
                      'inspect limiting slots and WAL filesystem headroom immediately')
            elif native_wal_warning is not None and retained >= native_wal_warning:
                issue('warning', 'native_wal', 'retained WAL reached the warning threshold, '
                      'inspect limiting slots and publication throughput')

    report = dict(report)
    if max_reader_seconds is not None:
        observation = report.get('reader_retention')
        seconds = observation.get('orphan_retention_seconds') if isinstance(observation, dict) else None
        if type(seconds) not in (int, float) or not 0 <= seconds < float('inf'):
            seconds = None
            retention_status = 'unknown'
            issue('unknown', 'reader_retention', 'orphan file retention setting is unavailable or invalid')
        elif seconds <= max_reader_seconds:
            retention_status = 'critical'
            issue('critical', 'reader_retention', 'orphan file retention must exceed the maximum reader transaction lifetime')
        else:
            retention_status = 'ok'
        report['reader_retention'] = dict(max_reader_seconds=max_reader_seconds, orphan_retention_seconds=seconds,
                                          status=retention_status)

    if reader_login:
        activity = report.get('reader_activity') or {}
        age = activity.get('oldest_seconds')
        count = activity.get('open_transactions')
        valid_age = type(age) in (int, float) and 0 <= age < float('inf')
        if valid_age and age >= max_reader_seconds:
            activity_status = 'critical'
            issue('critical', 'reader_activity', 'reader transaction reached the retention budget, review cleanup immediately')
        elif (activity.get('login') != reader_login or activity.get('unobservable_sessions') != 0
              or type(count) is not int or count < 0 or (count > 0 and not valid_age)
              or (count == 0 and age is not None)):
            activity_status = 'unknown'
            issue('unknown', 'reader_activity', 'verify reader login, activity tracking and session visibility')
        else:
            activity_status = 'ok'
        report['reader_activity'] = dict(activity, login=reader_login, status=activity_status)

    levels = {item['level'] for item in issues}
    status = next((level for level in ('critical', 'unknown', 'warning') if level in levels), 'ok')
    return dict(report, status=status, issues=issues, wal_response_bytes=wal_budget, native_wal=native_wal)


def positive(value):
    number = int(value)
    if number <= 0:
        raise argparse.ArgumentTypeError('expected a positive integer')
    return number


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--expect', action='append', default=[], metavar='SUBSCRIPTION',
                        help='require this native subscription to exist and be enabled, repeat as needed')
    parser.add_argument('--wal-response-bytes', type=positive,
                        help='warn below this additional budget for WAL generated before intervention')
    parser.add_argument('--native-wal-warning-bytes', type=positive,
                        help='warn at or above this retained WAL distance for registered slots in this database')
    parser.add_argument('--native-wal-critical-bytes', type=positive,
                        help='report critical at or above this retained WAL distance for registered slots in this database')
    parser.add_argument('--check-schema', action='store_true',
                        help='compare current source and target catalogs against frozen mappings')
    parser.add_argument('--max-reader-seconds', type=positive,
                        help='require orphan file retention in this session to exceed this reader transaction lifetime')
    parser.add_argument('--reader-login', help='check open transactions for a dedicated reader in this database')
    parser.add_argument('--timeout', type=positive, default=10, help='total psql timeout in seconds')
    args = parser.parse_args()
    if args.reader_login is not None and (not args.reader_login or args.max_reader_seconds is None):
        parser.error('--reader-login requires a nonempty login and --max-reader-seconds')
    if (args.native_wal_warning_bytes is not None and args.native_wal_critical_bytes is not None
            and args.native_wal_warning_bytes >= args.native_wal_critical_bytes):
        parser.error('--native-wal-warning-bytes must be lower than --native-wal-critical-bytes')
    try:
        report = sample(args.timeout, args.check_schema, check_reader_retention=args.max_reader_seconds is not None,
                        reader_login=args.reader_login)
        result = assess(report, args.expect, args.wal_response_bytes,
                        native_wal_warning=args.native_wal_warning_bytes,
                        native_wal_critical=args.native_wal_critical_bytes,
                        max_reader_seconds=args.max_reader_seconds, reader_login=args.reader_login)
    except subprocess.TimeoutExpired:
        result = dict(status='unknown', error='PostgreSQL check timed out')
    except (OSError, subprocess.CalledProcessError):
        result = dict(status='unknown', error='check psql, connection, extension version and administrator access')
    except (ValueError, TypeError, KeyError):
        result = dict(status='unknown', error='incomplete or incompatible PostgreSQL observations')
    print(json.dumps(result, sort_keys=True))
    return EXIT[result['status']]


if __name__ == '__main__':
    sys.exit(main())
