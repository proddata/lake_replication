use lake_replication_worker::credentials::{
    DIRECT_PASSWORDS_STDIN, DirectPasswords, NATIVE_LOGIN_STDIN, Settings,
};
use lake_replication_worker::logging::event as log_event;
use lake_replication_worker::managed::{native_bootstrap_query, native_control_query};
use lake_replication_worker::sql::sql_literal;
use lake_replication_worker::wire::{Client, Error as WireError, TlsConfig, address_is_loopback};
use std::env;
use std::io::{self, Write};
use std::path::Path;
use std::process::{Child, Command, Output, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

mod native_dispatch;
mod native_stream_dispatch;

#[derive(Debug)]
enum CycleError {
    Retry(String),
    Fatal(String),
}

fn main() {
    if let Err(error) = run() {
        log_event(
            "supervisor",
            "ERROR",
            "process_failed",
            &error.to_string(),
            &[],
        );
        std::process::exit(1);
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    if env::args_os().nth(1).as_deref() == Some("--reclaim-dropped-spill".as_ref()) {
        return native_stream_dispatch::reclaim_dropped(env::args().skip(2).collect());
    }
    let config = Config::from_env()?;
    let executable_directory = env::current_exe()?
        .parent()
        .ok_or("supervisor executable has no parent directory")?
        .to_owned();
    let initial_sync = executable_directory.join(binary_name("lake-replication-initial-sync"));
    let mut destination = config.connect()?;
    let native = env::var("LAKE_PUBLICATION_MODE").as_deref() == Ok("native");
    acquire_supervisor_lock(&mut destination, config.subscription_id, native)?;
    if native {
        if !cfg!(feature = "wal-direct-prototype") {
            return Err(
                "managed native publication requires the opt-in native worker build".into(),
            );
        }
        return run_native(&executable_directory, &mut destination, &config);
    }
    let mode = publication_mode(&mut destination, &config)?;
    validate_journal_publication_mode(&mode)?;
    let push_transport = push_subscription(&mut destination, config.subscription_id)?;
    if push_transport && !cfg!(feature = "push-prototype") {
        return Err("iceberg_push requires the optional push-prototype worker build".into());
    }
    let receiver = executable_directory.join(binary_name(if push_transport {
        "lake-replication-log-importer"
    } else {
        "lake-replication-receiver"
    }));
    let schema_push = if push_transport {
        let rows = destination.simple_query(&format!(
            "SELECT schema_enabled FROM lake_replication.push_bindings WHERE subscription_id={}",
            config.subscription_id
        ))?;
        rows.first()
            .and_then(|row| row.first())
            .and_then(Option::as_deref)
            == Some("t")
    } else {
        false
    };
    let publisher = executable_directory.join(binary_name(if schema_push {
        "lake-replication-push-publisher"
    } else {
        "lake-replication-publisher"
    }));
    require_binary(&receiver)?;
    require_binary(&publisher)?;
    if !push_transport {
        require_binary(&initial_sync)?;
    }
    control_query(
        &mut destination,
        &config,
        &format!(
            "SELECT lake_replication.start_service({}, {})",
            config.subscription_id,
            std::process::id()
        ),
    )?;
    let mut slot_contention = SlotContention::new(Duration::from_secs(5));
    let mut consecutive_failures = 0_u32;
    let mut injected_failures = config.inject_failures;

    loop {
        let (desired_state, subscription_state) = service_state(&mut destination, &config)?;
        if desired_state == "stopped" {
            stop(&mut destination, &config)?;
            log_event(
                "supervisor",
                "INFO",
                "stopped",
                "graceful stop requested",
                &[("subscription_id", config.subscription_id.to_string())],
            );
            return Ok(());
        }
        let initial_sync_pending = !push_transport
            && subscription_state != "streaming"
            && initial_copy_pending(&mut destination, &config)?;
        if subscription_state != "streaming" && !initial_sync_pending {
            report_cycle(&mut destination, &config, "paused", 0, 0)?;
            thread::sleep(config.poll_interval);
            continue;
        }

        let cycle = if initial_sync_pending {
            run_initial_sync(&initial_sync, &mut destination, &config).map(|()| (0, 0))
        } else if injected_failures > 0 {
            injected_failures -= 1;
            Err(CycleError::Retry(
                "lab-injected supervisor child failure".to_owned(),
            ))
        } else {
            run_cycle(
                &config,
                &receiver,
                &publisher,
                &mut destination,
                &mut consecutive_failures,
                &mut slot_contention,
                push_transport,
            )
        };
        if cycle.is_err()
            && config.config_generation > 0
            && launch_config_replaced(&mut destination, &config)?
        {
            log_event(
                "supervisor",
                "INFO",
                "configuration_replaced",
                "launch configuration was replaced; discarding the obsolete cycle result",
                &[
                    ("subscription_id", config.subscription_id.to_string()),
                    ("config_generation", config.config_generation.to_string()),
                ],
            );
            return Ok(());
        }
        match cycle {
            Ok((receiver_cycles, publisher_cycles)) => {
                consecutive_failures = 0;
                report_cycle(
                    &mut destination,
                    &config,
                    if initial_sync_pending {
                        "paused"
                    } else {
                        "running"
                    },
                    receiver_cycles,
                    publisher_cycles,
                )?;
                thread::sleep(config.poll_interval);
            }
            Err(CycleError::Fatal(error)) => {
                control_query(
                    &mut destination,
                    &config,
                    &format!(
                        "SELECT lake_replication.report_source_error({}, {})",
                        config.subscription_id,
                        sql_literal(&error)
                    ),
                )?;
                return Err(error.into());
            }
            Err(CycleError::Retry(error)) => {
                let delay = retry_delay(
                    config.base_backoff,
                    config.max_backoff,
                    consecutive_failures,
                );
                let delay = slot_contention
                    .remaining()
                    .map_or(delay, |left| delay.min(left.max(Duration::from_millis(10))));
                consecutive_failures = consecutive_failures.saturating_add(1);
                control_query(
                    &mut destination,
                    &config,
                    &format!(
                        "SELECT lake_replication.report_service_failure({}, {}, {})",
                        config.subscription_id,
                        sql_literal(&error),
                        delay.as_millis()
                    ),
                )?;
                log_event(
                    "supervisor",
                    "WARN",
                    "cycle_failed",
                    &format!(
                        "worker cycle failed; retrying in {}ms: {error}",
                        delay.as_millis()
                    ),
                    &[
                        ("subscription_id", config.subscription_id.to_string()),
                        ("retry_in_ms", delay.as_millis().to_string()),
                        ("consecutive_failures", consecutive_failures.to_string()),
                        ("error", error.clone()),
                    ],
                );
                if wait_for_retry_or_stop(&config, &mut destination, delay)? {
                    stop(&mut destination, &config)?;
                    log_event(
                        "supervisor",
                        "INFO",
                        "stopped",
                        "graceful stop requested during backoff",
                        &[("subscription_id", config.subscription_id.to_string())],
                    );
                    return Ok(());
                }
            }
        }
    }
}

fn launch_config_replaced(
    destination: &mut Client,
    config: &Config,
) -> Result<bool, Box<dyn std::error::Error>> {
    let rows = control_query(
        destination,
        config,
        &format!(
            "SELECT config_generation::text FROM lake_replication.worker_launch_config WHERE subscription_id={}",
            config.subscription_id
        ),
    )?;
    let Some(row) = rows.first() else {
        return Ok(true);
    };
    let current: i64 = field(row, 0, "launch configuration generation")?.parse()?;
    Ok(current != config.config_generation)
}

// A killed supervisor's PostgreSQL session may briefly outlive its OS
// process. Retry only explicit contention on the same startup connection.
// Reissuing after an ambiguous reply could acquire a session lock twice.
fn startup_lock<E>(
    mut acquire: impl FnMut() -> Result<bool, E>,
    delays: impl Iterator<Item = Duration>,
) -> Result<bool, E> {
    for delay in delays {
        if acquire()? {
            return Ok(true);
        }
        thread::sleep(delay);
    }
    acquire()
}

fn acquire_supervisor_lock(
    destination: &mut Client,
    subscription_id: i64,
    native: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let retries = if native { 20 } else { 0 };
    if !startup_lock(
        || try_acquire_supervisor_lock(destination, subscription_id),
        std::iter::repeat_n(Duration::from_millis(250), retries),
    )? {
        return Err(
            format!("subscription {subscription_id} already has an active supervisor").into(),
        );
    }
    Ok(())
}

fn control_query(
    destination: &mut Client,
    config: &Config,
    sql: &str,
) -> Result<Vec<Vec<Option<String>>>, Box<dyn std::error::Error>> {
    loop {
        match destination.simple_query(sql) {
            Ok(rows) => return Ok(rows),
            Err(WireError::Io(error)) => {
                let connection_error = format!("destination control connection lost: {error}");
                log_event(
                    "supervisor",
                    "WARN",
                    "destination_connection_lost",
                    &connection_error,
                    &[("subscription_id", config.subscription_id.to_string())],
                );
                let mut failures = 0_u32;
                loop {
                    let delay = retry_delay(config.base_backoff, config.max_backoff, failures);
                    failures = failures.saturating_add(1);
                    thread::sleep(delay);
                    let mut replacement = match config.connect() {
                        Ok(client) => client,
                        Err(error) => {
                            log_event(
                                "supervisor",
                                "WARN",
                                "destination_reconnect_failed",
                                &format!(
                                    "destination reconnect failed; retrying in {}ms: {error}",
                                    delay.as_millis()
                                ),
                                &[
                                    ("subscription_id", config.subscription_id.to_string()),
                                    ("retry_in_ms", delay.as_millis().to_string()),
                                    ("error", error.to_string()),
                                ],
                            );
                            continue;
                        }
                    };
                    match try_acquire_supervisor_lock(&mut replacement, config.subscription_id) {
                        Ok(true) => {}
                        Ok(false) => {
                            return Err(format!(
                                "subscription {} was claimed by another supervisor during reconnect",
                                config.subscription_id
                            )
                            .into());
                        }
                        Err(error) => {
                            log_event(
                                "supervisor",
                                "WARN",
                                "destination_lock_check_failed",
                                &format!(
                                    "destination reconnect lock check failed; retrying in {}ms: {error}",
                                    delay.as_millis()
                                ),
                                &[
                                    ("subscription_id", config.subscription_id.to_string()),
                                    ("retry_in_ms", delay.as_millis().to_string()),
                                    ("error", error.to_string()),
                                ],
                            );
                            continue;
                        }
                    }
                    if let Err(error) = require_journal_publication_mode(&mut replacement, config) {
                        if matches!(error.downcast_ref::<WireError>(), Some(WireError::Io(_))) {
                            continue;
                        }
                        return Err(error);
                    }
                    match replacement.simple_query(&format!(
                        "SELECT lake_replication.report_service_reconnected({}, {})",
                        config.subscription_id,
                        sql_literal(&connection_error)
                    )) {
                        Ok(_) => {
                            *destination = replacement;
                            log_event(
                                "supervisor",
                                "INFO",
                                "destination_connection_restored",
                                "destination control connection restored",
                                &[("subscription_id", config.subscription_id.to_string())],
                            );
                            break;
                        }
                        Err(WireError::Io(error)) => {
                            log_event(
                                "supervisor",
                                "WARN",
                                "destination_reconnect_interrupted",
                                &format!("destination reconnect was interrupted: {error}"),
                                &[
                                    ("subscription_id", config.subscription_id.to_string()),
                                    ("error", error.to_string()),
                                ],
                            );
                        }
                        Err(error) => return Err(error.into()),
                    }
                }
            }
            Err(error) => return Err(error.into()),
        }
    }
}

fn try_acquire_supervisor_lock(
    destination: &mut Client,
    subscription_id: i64,
) -> Result<bool, Box<dyn std::error::Error>> {
    let rows = destination.simple_query(&format!(
        "SELECT pg_try_advisory_lock(hashtextextended('lake-replication-supervisor:{subscription_id}', 0))::text"
    ))?;
    match field(
        rows.first().ok_or("advisory lock query returned no row")?,
        0,
        "advisory lock",
    )? {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err("invalid supervisor lock reply".into()),
    }
}

#[derive(Debug)]
struct ExpectedSource {
    system_identifier: String,
    database_oid: u32,
    database_name: String,
    timeline: u32,
    staged_lsn: u64,
}

#[derive(Debug)]
struct SourceObservation {
    system_identifier: String,
    database_oid: u32,
    timeline: u32,
    plugin: String,
    slot_type: String,
    database: String,
    temporary: bool,
    active: bool,
    wal_status: Option<String>,
    invalidation_reason: Option<String>,
    conflicting: bool,
    failover: bool,
    confirmed_lsn: u64,
    current_lsn: u64,
}

fn source_preflight(
    destination: &mut Client,
    config: &Config,
    busy: &mut SlotContention,
) -> Result<String, CycleError> {
    let expected_rows = control_query(
        destination,
        config,
        &format!(
            "SELECT src.system_identifier::text, src.database_oid::text, src.timeline::text, c.staged_lsn::text FROM lake_replication.subscriptions sub JOIN lake_replication.sources src USING (source_id) JOIN lake_replication.checkpoints c USING (subscription_id) WHERE sub.subscription_id={}",
            config.subscription_id
        ),
    )
    .map_err(|error| CycleError::Fatal(error.to_string()))?;
    let expected_row = expected_rows
        .first()
        .ok_or_else(|| CycleError::Fatal("subscription source metadata disappeared".into()))?;
    let expected = ExpectedSource {
        system_identifier: cycle_field(expected_row, 0, "expected system identifier")?.to_owned(),
        database_oid: parse_cycle(cycle_field(expected_row, 1, "expected database OID")?)?,
        database_name: config.source_database.clone(),
        timeline: parse_cycle(cycle_field(expected_row, 2, "expected timeline")?)?,
        staged_lsn: parse_lsn(cycle_field(expected_row, 3, "staged LSN")?)
            .map_err(CycleError::Fatal)?,
    };

    let mut candidate_errors = Vec::new();
    let mut retryable_failure = false;
    for address in &config.source_addresses {
        match inspect_source_candidate(config, address, &expected, busy) {
            Ok(observation) => {
                control_query(
                    destination,
                    config,
                    &format!(
                        "SELECT lake_replication.report_source_healthy({}, {}, {}, {}, {}::pg_lsn, {}::pg_lsn, {}, {})",
                        config.subscription_id,
                        observation.system_identifier,
                        observation.database_oid,
                        observation.timeline,
                        sql_literal(&format_lsn(observation.confirmed_lsn)),
                        sql_literal(&format_lsn(observation.current_lsn)),
                        sql_literal(address),
                        sql_literal(&candidate_errors.join(" | "))
                    ),
                )
                .map_err(|error| CycleError::Fatal(error.to_string()))?;
                return Ok(address.clone());
            }
            Err(CycleError::Retry(error)) => {
                retryable_failure = true;
                candidate_errors.push(format!("{address}: {error}"));
            }
            Err(CycleError::Fatal(error)) => {
                candidate_errors.push(format!("{address}: {error}"));
            }
        }
    }
    let error = format!(
        "no safe writable source endpoint: {}",
        candidate_errors.join(" | ")
    );
    if retryable_failure && !busy.remaining().is_some_and(|left| left.is_zero()) {
        Err(CycleError::Retry(error))
    } else {
        Err(CycleError::Fatal(error))
    }
}

fn inspect_source_candidate(
    config: &Config,
    address: &str,
    expected: &ExpectedSource,
    busy: &mut SlotContention,
) -> Result<SourceObservation, CycleError> {
    let mut source = config.connect_source(address).map_err(source_query_error)?;
    let identity_rows = source
        .simple_query(
            "SELECT (SELECT system_identifier::text FROM pg_control_system()), (SELECT oid::text FROM pg_database WHERE datname=current_database()), pg_is_in_recovery()::text",
        )
        .map_err(source_query_error)?;
    let identity = identity_rows
        .first()
        .ok_or_else(|| CycleError::Fatal("source identity query returned no row".into()))?;
    if parse_bool(cycle_field(identity, 2, "source recovery state")?)? {
        return Err(CycleError::Retry(
            "endpoint is a standby, not the writable leader".into(),
        ));
    }
    let timeline_rows = source
        .simple_query(
            "SELECT (('x' || substr(pg_walfile_name(pg_current_wal_flush_lsn()), 1, 8))::bit(32)::bigint)::text, pg_current_wal_flush_lsn()::text",
        )
        .map_err(source_query_error)?;
    let timeline = parse_cycle(cycle_field(
        timeline_rows
            .first()
            .ok_or_else(|| CycleError::Fatal("source timeline query returned no row".into()))?,
        0,
        "observed timeline",
    )?)?;
    let current_lsn = parse_lsn(cycle_field(
        timeline_rows
            .first()
            .ok_or_else(|| CycleError::Fatal("source timeline query returned no row".into()))?,
        1,
        "source current LSN",
    )?)
    .map_err(CycleError::Fatal)?;
    let slot_rows = source
        .simple_query(&format!(
            "SELECT plugin::text, slot_type, database::text, temporary::text, active::text, wal_status, invalidation_reason, conflicting::text, failover::text, COALESCE(confirmed_flush_lsn, '0/0')::text FROM pg_replication_slots WHERE slot_name={}",
            sql_literal(&config.slot)
        ))
        .map_err(source_query_error)?;
    let slot = slot_rows.first().ok_or_else(|| {
        CycleError::Fatal(format!(
            "logical replication slot {} is missing; controlled rebuild required",
            config.slot
        ))
    })?;
    let observation = SourceObservation {
        system_identifier: cycle_field(identity, 0, "observed system identifier")?.to_owned(),
        database_oid: parse_cycle(cycle_field(identity, 1, "observed database OID")?)?,
        timeline,
        plugin: cycle_field(slot, 0, "slot plugin")?.to_owned(),
        slot_type: cycle_field(slot, 1, "slot type")?.to_owned(),
        database: cycle_field(slot, 2, "slot database")?.to_owned(),
        temporary: parse_bool(cycle_field(slot, 3, "slot temporary")?)?,
        active: parse_bool(cycle_field(slot, 4, "slot active")?)?,
        wal_status: optional_cycle_field(slot, 5),
        invalidation_reason: optional_cycle_field(slot, 6),
        conflicting: parse_bool(cycle_field(slot, 7, "slot conflicting")?)?,
        failover: parse_bool(cycle_field(slot, 8, "slot failover")?)?,
        confirmed_lsn: parse_lsn(cycle_field(slot, 9, "slot confirmed LSN")?)
            .map_err(CycleError::Fatal)?,
        current_lsn,
    };
    let history = if observation.timeline > expected.timeline {
        let history_rows = source
            .simple_query(&format!(
                "SELECT pg_read_file('pg_wal/' || upper(lpad(to_hex({}), 8, '0')) || '.history')",
                observation.timeline
            ))
            .map_err(source_query_error)?;
        Some(
            cycle_field(
                history_rows.first().ok_or_else(|| {
                    CycleError::Fatal("timeline history query returned no row".into())
                })?,
                0,
                "timeline history",
            )?
            .to_owned(),
        )
    } else {
        None
    };
    validate_source_binding(expected, &observation, history.as_deref())
        .map_err(CycleError::Fatal)?;
    busy.observe(address, observation.active, Instant::now())?;
    Ok(observation)
}

fn validate_source_binding(
    expected: &ExpectedSource,
    observed: &SourceObservation,
    timeline_history: Option<&str>,
) -> Result<(), String> {
    if observed.system_identifier != expected.system_identifier
        || observed.database_oid != expected.database_oid
    {
        return Err(format!(
            "source identity mismatch: expected system/database {}/{}, observed {}/{}",
            expected.system_identifier,
            expected.database_oid,
            observed.system_identifier,
            observed.database_oid
        ));
    }
    if observed.plugin != "pgoutput"
        || observed.slot_type != "logical"
        || observed.database != expected.database_name
        || observed.temporary
    {
        return Err("replication slot does not have the required durable pgoutput identity".into());
    }
    if observed.conflicting
        || observed.invalidation_reason.is_some()
        || observed.wal_status.as_deref() == Some("lost")
    {
        return Err(format!(
            "replication slot is invalidated or has lost WAL: wal_status={:?} reason={:?}",
            observed.wal_status, observed.invalidation_reason
        ));
    }
    if observed.confirmed_lsn > expected.staged_lsn {
        return Err(format!(
            "source slot confirmed LSN {} is ahead of durable staged LSN {}",
            format_lsn(observed.confirmed_lsn),
            format_lsn(expected.staged_lsn)
        ));
    }
    if observed.timeline < expected.timeline {
        return Err(format!(
            "source timeline regressed from {} to {}",
            expected.timeline, observed.timeline
        ));
    }
    if observed.timeline > expected.timeline {
        if !observed.failover {
            return Err(
                "source timeline advanced but the logical slot is not failover-enabled".into(),
            );
        }
        let fork_lsn = ancestor_fork_lsn(
            timeline_history.ok_or("source timeline history is unavailable")?,
            expected.timeline,
        )?
        .ok_or_else(|| {
            format!(
                "timeline {} is not a documented descendant of {}",
                observed.timeline, expected.timeline
            )
        })?;
        if expected.staged_lsn > fork_lsn {
            return Err(format!(
                "new timeline forked at {} before durable staged LSN {}",
                format_lsn(fork_lsn),
                format_lsn(expected.staged_lsn)
            ));
        }
    }
    Ok(())
}

fn ancestor_fork_lsn(history: &str, ancestor: u32) -> Result<Option<u64>, String> {
    for line in history.lines() {
        let content = line.split('#').next().unwrap_or("").trim();
        if content.is_empty() {
            continue;
        }
        let mut fields = content.split_whitespace();
        let timeline = fields.next().ok_or("timeline history is malformed")?;
        let lsn = fields.next().ok_or("timeline history is malformed")?;
        let timeline = u32::from_str_radix(timeline, 16)
            .map_err(|_| "timeline history contains an invalid timeline")?;
        if timeline == ancestor {
            return parse_lsn(lsn).map(Some);
        }
    }
    Ok(None)
}

fn source_query_error(error: WireError) -> CycleError {
    match error {
        WireError::Io(_) => CycleError::Retry(format!("source connection failed: {error}")),
        WireError::ServerStarting(_) => {
            CycleError::Retry(format!("source connection rejected: {error}"))
        }
        WireError::Server(ref message) if retryable_source_sqlstate(message) => {
            CycleError::Retry(format!("source connection rejected: {error}"))
        }
        _ => CycleError::Fatal(format!("source inspection failed: {error}")),
    }
}

fn retryable_source_sqlstate(message: &str) -> bool {
    let code = message
        .split_ascii_whitespace()
        .find_map(|field| field.strip_prefix("C="));
    code.is_some_and(|code| {
        code.starts_with("08") || matches!(code, "53300" | "57P01" | "57P02" | "57P03")
    })
}

fn cycle_field<'a>(
    row: &'a [Option<String>],
    index: usize,
    name: &str,
) -> Result<&'a str, CycleError> {
    row.get(index)
        .and_then(Option::as_deref)
        .ok_or_else(|| CycleError::Fatal(format!("missing {name}")))
}

fn optional_cycle_field(row: &[Option<String>], index: usize) -> Option<String> {
    row.get(index).and_then(|value| value.clone())
}

fn parse_cycle<T: std::str::FromStr>(value: &str) -> Result<T, CycleError> {
    value
        .parse()
        .map_err(|_| CycleError::Fatal(format!("invalid source metadata value {value}")))
}

fn parse_bool(value: &str) -> Result<bool, CycleError> {
    match value {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(CycleError::Fatal(format!("invalid boolean {value}"))),
    }
}

fn parse_lsn(value: &str) -> Result<u64, String> {
    let (high, low) = value
        .split_once('/')
        .ok_or_else(|| format!("invalid LSN {value}"))?;
    let high = u64::from_str_radix(high, 16).map_err(|_| format!("invalid LSN {value}"))?;
    let low = u64::from_str_radix(low, 16).map_err(|_| format!("invalid LSN {value}"))?;
    Ok((high << 32) | low)
}

fn format_lsn(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xffff_ffff)
}

fn initial_copy_pending(
    destination: &mut Client,
    config: &Config,
) -> Result<bool, Box<dyn std::error::Error>> {
    let rows = control_query(
        destination,
        config,
        &format!(
            "SELECT (received_lsn = '0/0' AND staged_lsn = '0/0' \
             AND published_lsn = '0/0' AND acknowledged_lsn = '0/0')::text \
             FROM lake_replication.checkpoints WHERE subscription_id={}",
            config.subscription_id
        ),
    )?;
    Ok(field(
        rows.first().ok_or("checkpoint disappeared")?,
        0,
        "initial-copy state",
    )? == "true")
}

fn run_initial_sync(
    path: &Path,
    destination: &mut Client,
    config: &Config,
) -> Result<(), CycleError> {
    // Child JSON logs flow directly to the supervisor log, avoiding an
    // unbounded output buffer during large initial copies.
    let mut child = Command::new(path)
        .spawn()
        .map_err(|error| CycleError::Retry(format!("could not start initial sync: {error}")))?;
    loop {
        match child.try_wait() {
            Ok(Some(status)) if status.success() => return Ok(()),
            Ok(Some(status)) => {
                return Err(CycleError::Retry(format!(
                    "initial sync exited with {status}"
                )));
            }
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(CycleError::Retry(format!(
                    "could not monitor initial sync: {error}"
                )));
            }
            Ok(None) => {}
        }
        match service_state(destination, config) {
            Ok((desired, _)) if desired == "stopped" => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(CycleError::Retry(
                    "initial sync stopped by request".to_owned(),
                ));
            }
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(CycleError::Retry(format!(
                    "could not check initial-sync state: {error}"
                )));
            }
            _ => {}
        }
        thread::sleep(config.poll_interval);
    }
}

fn push_subscription(
    destination: &mut Client,
    subscription: i64,
) -> Result<bool, Box<dyn std::error::Error>> {
    let rows = destination
        .simple_query("SELECT to_regclass('lake_replication.push_bindings') IS NOT NULL")?;
    if rows
        .first()
        .and_then(|row| row.first())
        .and_then(Option::as_deref)
        != Some("t")
    {
        return Ok(false);
    }
    let rows = destination.simple_query(&format!(
        "SELECT EXISTS(SELECT FROM lake_replication.push_bindings WHERE subscription_id={subscription})"))?;
    Ok(rows
        .first()
        .and_then(|row| row.first())
        .and_then(Option::as_deref)
        == Some("t"))
}

// Resolve the persisted mode before either worker path can start. Existing
// extension versions lack this column, so preserve the journal default.
fn require_journal_publication_mode(
    destination: &mut Client,
    config: &Config,
) -> Result<(), Box<dyn std::error::Error>> {
    validate_journal_publication_mode(&publication_mode(destination, config)?)?;
    Ok(())
}

fn publication_mode(
    destination: &mut Client,
    config: &Config,
) -> Result<String, Box<dyn std::error::Error>> {
    let rows = destination.simple_query(&format!(
        "SELECT CASE WHEN to_jsonb(launch) ? 'publication_mode'
         THEN to_jsonb(launch)->>'publication_mode' ELSE 'journaled' END
         FROM lake_replication.worker_launch_config launch WHERE subscription_id={}",
        config.subscription_id,
    ))?;
    let Some(row) = rows.first() else {
        // Manually supervised legacy subscriptions may lack a launcher row.
        if config.config_generation == 0 {
            return Ok("journaled".into());
        }
        return Err("subscription launch configuration is missing".into());
    };
    Ok(field(row, 0, "publication mode")?.to_owned())
}

fn validate_journal_publication_mode(mode: &str) -> Result<(), &'static str> {
    match mode {
        "journaled" => Ok(()),
        "native" => Err("managed native publication admission is unavailable"),
        _ => Err("unknown supervisor publication mode"),
    }
}

fn run_native(
    executable_directory: &Path,
    destination: &mut Client,
    config: &Config,
) -> Result<(), Box<dyn std::error::Error>> {
    if config.config_generation <= 0
        || config.source_addresses.as_slice() != [config.destination_address.as_str()]
        || config.source_database != config.destination_database
        || !address_is_loopback(&config.destination_address)
        || config.source_tls.is_some()
        || config.destination_tls.is_some()
    {
        return Err(
            "managed native publication requires a single loopback database connection policy"
                .into(),
        );
    }
    let initialize = executable_directory.join(binary_name("lake-replication-direct-init"));
    let capture = executable_directory.join(binary_name("lake-replication-direct"));
    require_binary(&initialize)?;
    require_binary(&capture)?;
    let subscription = config.subscription_id;
    let generation = config.config_generation;
    let publication = required("LAKE_PUBLICATION")?;
    let target = required("LAKE_DESTINATION_SCHEMA")?;
    native_bootstrap_query(
        destination,
        &format!(
            "SELECT lake_replication.start_native_service({subscription},{generation},{})",
            std::process::id()
        ),
    )?;
    let mut consecutive_failures = 0;
    let mut initializing = true;
    let mut last_init_failed = false;
    loop {
        let desired = native_desired_state(destination, config, initializing)?;
        if desired == "stopped" {
            report_native_stopped(destination, config)?;
            return Ok(());
        }
        let rows = native_bootstrap_query(
            destination,
            &format!(
                "SELECT control_schema, activated::text, cdc_buffer_bytes::text FROM lake_replication.prepare_native_worker({subscription},{generation})"
            ),
        )?;
        let prepared = match native_dispatch::parse_prepared_worker(&rows, subscription)? {
            native_dispatch::Admission::Parked => return Ok(()),
            native_dispatch::Admission::WaitingForKeeper => {
                thread::sleep(Duration::from_millis(500));
                continue;
            }
            native_dispatch::Admission::Ready(prepared) => prepared,
        };
        let capturing = prepared.phase == native_dispatch::Phase::Capture;
        if last_init_failed && !capturing {
            // Only a fresh admission after keeper cleanup may decide that the
            // final initializer attempt failed to commit activation.
            return park_native_retries(destination, config);
        }
        if initializing && capturing {
            consecutive_failures = 0;
        }
        initializing = !capturing;
        last_init_failed = false;
        let streaming = if capturing {
            match native_stream_dispatch::prepare(destination, config)? {
                native_stream_dispatch::Dispatch::Ordinary => None,
                native_stream_dispatch::Dispatch::Retired => return Ok(()),
                native_stream_dispatch::Dispatch::Streaming(settings) => Some(settings),
            }
        } else {
            None
        };
        let mut command = Command::new(if capturing { &capture } else { &initialize });
        if capturing {
            native_control_query(
                destination,
                &format!(
                    "SELECT lake_replication.report_native_service_cycle({subscription},{generation})"
                ),
            )?;
        }
        command
            .stdin(Stdio::piped())
            .env(DIRECT_PASSWORDS_STDIN, "1")
            .env("LAKE_DIRECT_EXPERIMENT", "1")
            .env("LAKE_DIRECT_ADDRESS", &config.destination_address)
            .env("LAKE_DIRECT_DATABASE", &config.destination_database)
            .env("LAKE_DIRECT_USER", &config.destination_user)
            .env("LAKE_DIRECT_SOURCE_USER", &config.source_user)
            .env("LAKE_DIRECT_SLOT", &config.slot)
            .env("LAKE_DIRECT_PUBLICATION", &publication)
            .env("LAKE_DIRECT_TARGET_SCHEMA", &target)
            .env("LAKE_DIRECT_CONTROL_SCHEMA", prepared.control_schema)
            .env("LAKE_DIRECT_SLOT_PROVISIONING", "preprovisioned")
            .env("LAKE_DIRECT_MAX_COMMITS", "continuous")
            .env(
                "LAKE_DIRECT_MAX_BYTES",
                prepared.cdc_buffer_bytes.to_string(),
            )
            .env("LAKE_DIRECT_PUBLISH_INTERVAL_MS", "1000")
            .env("LAKE_DIRECT_BATCH_MAX_TRANSACTIONS", "32")
            .env("LAKE_SUBSCRIPTION_ID", subscription.to_string())
            .env("LAKE_CONFIG_GENERATION", generation.to_string())
            .env_remove("LAKE_DIRECT_STREAMING")
            .env_remove(NATIVE_LOGIN_STDIN)
            .env_remove("LAKE_DESTINATION_PASSWORD")
            .env_remove("LAKE_SOURCE_PASSWORD")
            .env_remove("LAKE_DIRECT_PASSWORD")
            .env_remove("LAKE_DIRECT_SOURCE_PASSWORD");
        if let Some(stream) = &streaming {
            stream.settings.configure(&mut command);
        }
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::process::CommandExt;
            let supervisor_pid = std::process::id() as libc::pid_t;
            // The child must exit if the supervisor is killed before it can reap it.
            // Check the parent after installing the signal to close the fork race.
            unsafe {
                command.pre_exec(move || {
                    if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
                        return Err(io::Error::last_os_error());
                    }
                    if libc::getppid() != supervisor_pid {
                        return Err(io::Error::from(io::ErrorKind::BrokenPipe));
                    }
                    Ok(())
                });
            }
        }
        let mut child = command.spawn()?;
        let transfer = child
            .stdin
            .take()
            .ok_or_else(|| io::Error::other("native worker stdin pipe is unavailable"))
            .and_then(|input| {
                DirectPasswords::write(
                    input,
                    config.destination_password.as_deref(),
                    config.source_password.as_deref(),
                )
            });
        if let Err(error) = transfer {
            let _ = child.kill();
            let _ = child.wait();
            return Err(format!("could not send native worker credentials: {error}").into());
        }
        let mut next_sample = Instant::now() + Duration::from_secs(1);
        let outcome =
            (|| -> Result<Option<std::process::ExitStatus>, Box<dyn std::error::Error>> {
                loop {
                    if let Some(status) = child.try_wait()? {
                        // A quota refusal can exit before the first periodic sample.
                        if let Some(stream) = streaming.as_deref() {
                            sample_capture(destination, config, child.id(), Some(stream), false)?;
                        }
                        return Ok(Some(status));
                    }
                    // Avoid reconnecting the control connection while a child is
                    // active. Losing the supervisor lock requires reaping first.
                    if native_desired_state(destination, config, initializing)? != "running" {
                        return Ok(None);
                    }
                    if capturing && Instant::now() >= next_sample {
                        sample_capture(
                            destination,
                            config,
                            child.id(),
                            streaming.as_deref(),
                            true,
                        )?;
                        let seconds = if streaming.is_some() { 2 } else { 10 };
                        next_sample = Instant::now() + Duration::from_secs(seconds);
                    }
                    thread::sleep(config.poll_interval);
                }
            })();
        if !matches!(outcome, Ok(Some(_))) {
            let _ = child.kill();
            let _ = child.wait();
        }
        let Some(status) = outcome? else {
            report_native_stopped(destination, config)?;
            return Ok(());
        };
        if !capturing && status.success() {
            consecutive_failures = 0;
            continue;
        }
        if capturing
            && status.code() == Some(lake_replication_worker::managed::NATIVE_BUFFER_LIMIT_EXIT)
        {
            native_control_query(
                destination,
                &format!(
                    "SELECT lake_replication.report_native_buffer_limit({subscription},{generation})"
                ),
            )?;
            return Ok(());
        }
        if consecutive_failures == 8 {
            if initializing {
                last_init_failed = true;
                continue;
            }
            return park_native_retries(destination, config);
        }
        let delay = retry_delay(
            config.base_backoff,
            config.max_backoff,
            consecutive_failures,
        );
        consecutive_failures += 1;
        let report = if initializing {
            native_bootstrap_query
        } else {
            native_control_query
        };
        report(
            destination,
            &format!(
                "SELECT lake_replication.report_native_service_failure({subscription},{generation},{},{})",
                sql_literal(&format!("managed native worker exited with {status}")),
                delay.as_millis()
            ),
        )?;
        let deadline = Instant::now() + delay;
        while let Some(remaining) = deadline.checked_duration_since(Instant::now()) {
            thread::sleep(remaining.min(config.poll_interval));
            if native_desired_state(destination, config, initializing)? != "running" {
                report_native_stopped(destination, config)?;
                return Ok(());
            }
        }
    }
}

fn park_native_retries(
    destination: &mut Client,
    config: &Config,
) -> Result<(), Box<dyn std::error::Error>> {
    native_control_query(
        destination,
        &format!(
            "SELECT lake_replication.report_native_retry_exhausted({},{})",
            config.subscription_id, config.config_generation
        ),
    )?;
    Ok(())
}

fn sample_capture(
    destination: &mut Client,
    config: &Config,
    pid: u32,
    streaming: Option<&native_stream_dispatch::Stream>,
    running: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let supervisor = std::process::id();
    let subscription = config.subscription_id;
    let generation = config.config_generation;
    let rss = running
        .then(|| std::fs::read_to_string(format!("/proc/{pid}/status")).ok())
        .flatten()
        .and_then(|status| native_rss_bytes(&status))
        .map_or_else(|| "NULL".to_owned(), |bytes| bytes.to_string());
    let mut query = format!(
        "SELECT lake_replication.sample_native_worker({subscription},{generation},{supervisor},{pid},{rss})"
    );
    if let Some(stream) = streaming {
        let sample = stream.sample()?;
        query.push_str(&format!("; SELECT lake_replication.sample_native_spill({subscription},{generation},{supervisor},{pid},{}::jsonb)",sql_literal(&sample)));
    }
    native_control_query(destination, &query)?;
    Ok(())
}

fn native_rss_bytes(status: &str) -> Option<i64> {
    let mut fields = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))?
        .split_whitespace();
    let kib = fields.next()?.parse::<i64>().ok()?;
    if kib < 0 || fields.next()? != "kB" {
        return None;
    }
    kib.checked_mul(1024)
}

fn native_desired_state(
    destination: &mut Client,
    config: &Config,
    initializing: bool,
) -> Result<String, Box<dyn std::error::Error>> {
    let query = if initializing {
        native_bootstrap_query
    } else {
        native_control_query
    };
    let rows = query(
        destination,
        &format!(
            "SELECT desired_state FROM lake_replication.native_service_state({},{})",
            config.subscription_id, config.config_generation
        ),
    )?;
    let row = rows
        .first()
        .ok_or("native service status row disappeared")?;
    Ok(field(row, 0, "native desired state")?.to_owned())
}

fn report_native_stopped(
    destination: &mut Client,
    config: &Config,
) -> Result<(), Box<dyn std::error::Error>> {
    native_control_query(
        destination,
        &format!(
            "SELECT lake_replication.report_native_service_stopped({},{})",
            config.subscription_id, config.config_generation
        ),
    )?;
    Ok(())
}

fn run_cycle(
    config: &Config,
    receiver: &Path,
    publisher: &Path,
    destination: &mut Client,
    consecutive_failures: &mut u32,
    busy: &mut SlotContention,
    push_transport: bool,
) -> Result<(i64, i64), CycleError> {
    let trace_publication = env::var("LAKE_TRACE_TRANSACTIONS").as_deref() == Ok("1");
    // Older servers do not define this opt-in GUC; preserve immediate draining.
    let rows = destination
        .simple_query(
            "SELECT coalesce(current_setting('lake_replication.publish_interval_ms',true),'0')",
        )
        .map_err(|error| {
            CycleError::Retry(format!("could not read publication interval: {error}"))
        })?;
    let milliseconds = cycle_field(
        rows.first()
            .ok_or_else(|| CycleError::Fatal("publication interval is missing".into()))?,
        0,
        "publication interval",
    )?
    .parse::<u64>()
    .map_err(|_| CycleError::Fatal("invalid publication interval".into()))?;
    if milliseconds > 60000 {
        return Err(CycleError::Fatal(
            "publication interval exceeds 60000 milliseconds".into(),
        ));
    }
    let publication_interval = Duration::from_millis(milliseconds);

    let source_address = if push_transport {
        config
            .source_addresses
            .first()
            .ok_or_else(|| CycleError::Fatal("push source address missing".into()))?
            .clone()
    } else {
        source_preflight(destination, config, busy)?
    };
    // Inherit child logs rather than buffering an unbounded streamed transaction.
    let mut command = Command::new(receiver);
    command
        .env("LAKE_SOURCE_ADDRESS", source_address)
        .env(
            "LAKE_RECEIVER_IDLE_TIMEOUT_MS",
            config.receiver_idle_timeout.as_millis().to_string(),
        )
        .env("LAKE_RECEIVER_PERSISTENT", "1")
        .env("LAKE_MAX_TRANSACTIONS", "64");
    if push_transport {
        command.env("LAKE_PUSH_MAX_BATCHES", "64");
    }
    let mut child = MonitoredChild(
        command
            .spawn()
            .map_err(|error| CycleError::Retry(format!("could not start receiver: {error}")))?,
    );
    // Long-lived receivers must expose activity before the process exits.
    report_cycle(destination, config, "running", 1, 0)
        .map_err(|error| CycleError::Retry(error.to_string()))?;
    let mut published = 0;
    let mut pending_since: Option<Instant> = None;
    let mut heartbeat = Instant::now();
    loop {
        let status = child
            .0
            .try_wait()
            .map_err(|error| CycleError::Retry(format!("could not monitor receiver: {error}")))?;
        // DROP holds the service row locked while cleaning the source slot.
        // A plain MVCC read would see the old running state until DROP commits,
        // while DROP waits for this receiver to release that same slot.
        let rows = destination
            .simple_query(&format!(
                "SELECT ss.desired_state, s.state FROM lake_replication.service_status ss \
             JOIN lake_replication.subscriptions s USING (subscription_id) \
             WHERE ss.subscription_id={} FOR SHARE OF ss NOWAIT",
                config.subscription_id
            ))
            .map_err(|error| {
                CycleError::Retry(format!("receiver control state unavailable: {error}"))
            })?;
        let should_stop = match rows.first() {
            None => true,
            Some(row) => {
                cycle_field(row, 0, "desired state")? == "stopped"
                    || cycle_field(row, 1, "subscription state")? != "streaming"
            }
        };
        if should_stop {
            // Drop kills and reaps the child before the outer loop acknowledges
            // a stop or pause. Never publish after observing that request.
            return Ok((0, published));
        }
        if let Some(status) = status {
            if !status.success() {
                let message = format!("receiver exited with {status}; see child log");
                return Err(if push_transport {
                    CycleError::Fatal(message)
                } else {
                    CycleError::Retry(message)
                });
            }
        }
        // Drain durable work even while decoding an unrelated/uncommitted
        // source transaction. A persistent receiver must not starve publication.
        let pending = has_pending_transactions(destination, config)
            .map_err(|error| CycleError::Fatal(error.to_string()))?;
        if !pending {
            pending_since = None;
        }
        // Coalescing must not leave the bounded receiver waiting on a full
        // journal for the entire delay. Drain early under count/byte pressure.
        let journal_pressure = pending
            && !publication_interval.is_zero()
            && journal_under_pressure(destination, config)
                .map_err(|error| CycleError::Fatal(error.to_string()))?;
        let publish_ready = pending
            && (
                // A one-shot receiver must drain before this cycle returns.
                status.is_some()
                    || journal_pressure
                    || pending_since.get_or_insert_with(Instant::now).elapsed()
                        >= publication_interval
            );
        if publish_ready {
            let flush_reason = if status.is_some() {
                "receiver_exit"
            } else if journal_pressure {
                "journal_pressure"
            } else if publication_interval.is_zero() {
                "immediate"
            } else {
                "interval"
            };
            // A draining child cannot apply this supervisor's next window or
            // check journal pressure/stop state between its own batches. Return
            // after one batch while coalescing a live stream; the next loop
            // applies the same policy to arrivals during publication. Immediate
            // mode and receiver-exit draining retain their existing budget.
            let max_batches = if !publication_interval.is_zero() && status.is_none() {
                1
            } else {
                config.publisher_max_batches
            };
            log_event(
                "supervisor",
                "INFO",
                "publication_flush",
                "Publishing durable work under the configured coalescing policy",
                &[
                    ("subscription_id", config.subscription_id.to_string()),
                    ("reason", flush_reason.to_owned()),
                    ("publish_interval_ms", milliseconds.to_string()),
                    ("max_batches", max_batches.to_string()),
                    (
                        "pending_elapsed_ms",
                        pending_since
                            .map(|started| started.elapsed().as_millis())
                            .unwrap_or(0)
                            .to_string(),
                    ),
                ],
            );
            let mut command = Command::new(publisher);
            command
                .env_remove("LAKE_SOURCE_PASSWORD")
                .env("LAKE_MAX_BATCHES", max_batches.to_string())
                .env("LAKE_PUBLICATION_FLUSH_REASON", flush_reason);
            let output = if trace_publication {
                let started_unix_ms = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis();
                let started = Instant::now();
                let child = command
                    .stdin(Stdio::null())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .spawn()
                    .map_err(|error| {
                        CycleError::Retry(format!("could not start publisher: {error}"))
                    })?;
                log_event(
                    "supervisor",
                    "INFO",
                    "publisher_spawn",
                    "Opt-in publisher startup timing",
                    &[
                        ("child_pid", child.id().to_string()),
                        ("database", config.destination_database.clone()),
                        ("subscription_id", config.subscription_id.to_string()),
                        ("generation", config.config_generation.to_string()),
                        ("started_unix_ms", started_unix_ms.to_string()),
                        (
                            "spawn_elapsed_us",
                            started.elapsed().as_micros().to_string(),
                        ),
                    ],
                );
                child.wait_with_output()
            } else {
                command.output()
            }
            .map_err(|error| CycleError::Retry(format!("could not start publisher: {error}")))?;
            ensure_success("publisher", &output).map_err(CycleError::Retry)?;
            published += 1;
            pending_since = None;
        }
        if status.is_some() {
            return Ok((0, published));
        }
        if heartbeat.elapsed() >= Duration::from_secs(1) {
            report_cycle(destination, config, "running", 0, published)
                .map_err(|error| CycleError::Retry(error.to_string()))?;
            published = 0;
            *consecutive_failures = 0;
            heartbeat = Instant::now();
        }
        thread::sleep(config.poll_interval);
    }
}

// All return/error paths release the source slot and reap the receiver.
struct MonitoredChild(Child);
impl Drop for MonitoredChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn ensure_success(worker: &str, output: &Output) -> Result<(), String> {
    if output.status.success() {
        // Command::output captures child streams. Forward successful JSON-lines
        // records so receiver and publisher events reach the supervisor's log.
        let _ = io::stdout().write_all(&output.stdout);
        let _ = io::stdout().flush();
        let _ = io::stderr().write_all(&output.stderr);
        let _ = io::stderr().flush();
        return Ok(());
    }
    let stderr = String::from_utf8_lossy(&output.stderr);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let detail = if stderr.trim().is_empty() {
        stdout.trim()
    } else {
        stderr.trim()
    };
    Err(format!(
        "{worker} exited with {}: {}",
        output.status,
        truncate(detail, 2000)
    ))
}

fn service_state(
    destination: &mut Client,
    config: &Config,
) -> Result<(String, String), Box<dyn std::error::Error>> {
    let rows = control_query(
        destination,
        config,
        &format!(
            "SELECT ss.desired_state, s.state FROM lake_replication.service_status ss JOIN lake_replication.subscriptions s USING (subscription_id) WHERE ss.subscription_id={}",
            config.subscription_id
        ),
    )?;
    let row = rows.first().ok_or("service status row disappeared")?;
    Ok((
        field(row, 0, "desired state")?.to_owned(),
        field(row, 1, "subscription state")?.to_owned(),
    ))
}

fn has_pending_transactions(
    destination: &mut Client,
    config: &Config,
) -> Result<bool, Box<dyn std::error::Error>> {
    let rows = control_query(
        destination,
        config,
        &format!(
            "SELECT (staged_lsn > published_lsn)::text FROM lake_replication.checkpoints WHERE subscription_id={}",
            config.subscription_id
        ),
    )?;
    Ok(field(
        rows.first().ok_or("checkpoint disappeared")?,
        0,
        "pending state",
    )? == "true")
}

fn journal_under_pressure(
    destination: &mut Client,
    config: &Config,
) -> Result<bool, Box<dyn std::error::Error>> {
    let rows = control_query(
        destination,
        config,
        &format!(
            "SELECT (count(t.transaction_id)>=p.max_transactions OR \
         coalesce(sum(t.journal_payload_bytes),0)*4>=p.max_payload_bytes::numeric*3)::text \
         FROM lake_replication.journal_limits p LEFT JOIN lake_replication.transactions t \
         ON t.subscription_id=p.subscription_id AND t.state<>'published' \
         WHERE p.subscription_id={} GROUP BY p.max_transactions,p.max_payload_bytes",
            config.subscription_id
        ),
    )?;
    Ok(field(
        rows.first().ok_or("journal limits disappeared")?,
        0,
        "journal pressure",
    )? == "true")
}

fn report_cycle(
    destination: &mut Client,
    config: &Config,
    state: &str,
    receiver_increment: i64,
    publisher_increment: i64,
) -> Result<(), Box<dyn std::error::Error>> {
    control_query(
        destination,
        config,
        &format!(
            "SELECT lake_replication.report_service_cycle({}, {}, {receiver_increment}, {publisher_increment})",
            config.subscription_id,
            sql_literal(state)
        ),
    )?;
    Ok(())
}

fn stop(destination: &mut Client, config: &Config) -> Result<(), Box<dyn std::error::Error>> {
    control_query(
        destination,
        config,
        &format!(
            "SELECT lake_replication.report_service_stopped({})",
            config.subscription_id
        ),
    )?;
    Ok(())
}

fn wait_for_retry_or_stop(
    config: &Config,
    destination: &mut Client,
    delay: Duration,
) -> Result<bool, Box<dyn std::error::Error>> {
    let mut remaining = delay;
    while !remaining.is_zero() {
        let interval = remaining.min(config.poll_interval);
        thread::sleep(interval);
        remaining = remaining.saturating_sub(interval);
        if service_state(destination, config)?.0 == "stopped" {
            return Ok(true);
        }
    }
    Ok(false)
}

fn retry_delay(base: Duration, maximum: Duration, failures: u32) -> Duration {
    let multiplier = 1_u32.checked_shl(failures.min(20)).unwrap_or(u32::MAX);
    base.saturating_mul(multiplier).min(maximum)
}

struct Config {
    source_addresses: Vec<String>,
    destination_address: String,
    source_user: String,
    source_password: Option<String>,
    source_tls: Option<TlsConfig>,
    destination_user: String,
    destination_password: Option<String>,
    destination_tls: Option<TlsConfig>,
    source_database: String,
    destination_database: String,
    slot: String,
    subscription_id: i64,
    config_generation: i64,
    poll_interval: Duration,
    receiver_idle_timeout: Duration,
    base_backoff: Duration,
    max_backoff: Duration,
    publisher_max_batches: u64,
    inject_failures: u32,
}

impl Config {
    fn from_env() -> Result<Self, Box<dyn std::error::Error>> {
        let mut settings = Settings::from_env()?;
        let legacy_user = value("LAKE_USER", "postgres");
        let source_addresses = source_addresses()?;
        let destination_address = value("LAKE_DESTINATION_ADDRESS", "127.0.0.1:55434");
        let destination_user = settings.destination_user()?;
        let destination_password = settings.optional("LAKE_DESTINATION_PASSWORD");
        let destination_tls = tls_config(&settings, "LAKE_DESTINATION", &[&destination_address])?;
        let destination_database = value("LAKE_DESTINATION_DATABASE", "analytics");
        let subscription_id: i64 = required("LAKE_SUBSCRIPTION_ID")?.parse()?;
        settings.load_subscription_source_credentials(
            subscription_id,
            &destination_address,
            &destination_user,
            &destination_database,
            destination_password.as_deref(),
            destination_tls.as_ref(),
        )?;
        let source_address_refs = source_addresses
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        let config = Self {
            source_tls: tls_config(&settings, "LAKE_SOURCE", &source_address_refs)?,
            destination_tls,
            source_addresses,
            destination_address,
            source_user: settings.value("LAKE_SOURCE_USER", &legacy_user),
            source_password: settings.optional("LAKE_SOURCE_PASSWORD"),
            destination_user,
            destination_password,
            source_database: value("LAKE_SOURCE_DATABASE", "application"),
            destination_database,
            slot: required("LAKE_SLOT")?,
            subscription_id,
            config_generation: value("LAKE_CONFIG_GENERATION", "0").parse()?,
            poll_interval: milliseconds("LAKE_SUPERVISOR_POLL_MS", "250")?,
            receiver_idle_timeout: milliseconds("LAKE_RECEIVER_IDLE_TIMEOUT_MS", "1000")?,
            base_backoff: milliseconds("LAKE_SUPERVISOR_BASE_BACKOFF_MS", "1000")?,
            max_backoff: milliseconds("LAKE_SUPERVISOR_MAX_BACKOFF_MS", "30000")?,
            publisher_max_batches: value("LAKE_SUPERVISOR_PUBLISHER_MAX_BATCHES", "10").parse()?,
            inject_failures: value("LAKE_SUPERVISOR_INJECT_FAILURES", "0").parse()?,
        };
        if config.poll_interval.is_zero()
            || config.receiver_idle_timeout.is_zero()
            || config.base_backoff.is_zero()
            || config.max_backoff < config.base_backoff
            || config.publisher_max_batches == 0
            || config.config_generation < 0
        {
            return Err("supervisor timing and batch limits must be positive and ordered".into());
        }
        Ok(config)
    }

    fn connect(&self) -> Result<Client, lake_replication_worker::wire::Error> {
        Client::connect_named_secure(
            self.destination_address.as_str(),
            &self.destination_user,
            &self.destination_database,
            false,
            &format!("lake-replication-supervisor:{}", self.subscription_id),
            self.destination_password.as_deref(),
            self.destination_tls.as_ref(),
        )
    }

    fn connect_source(
        &self,
        address: &str,
    ) -> Result<Client, lake_replication_worker::wire::Error> {
        Client::connect_named_secure(
            address,
            &self.source_user,
            &self.source_database,
            false,
            &format!("lake-replication-source-check:{}", self.subscription_id),
            self.source_password.as_deref(),
            self.source_tls.as_ref(),
        )
    }
}

fn tls_config(
    settings: &Settings,
    prefix: &str,
    addresses: &[&str],
) -> Result<Option<TlsConfig>, Box<dyn std::error::Error>> {
    let default_mode = if addresses.iter().all(|address| address_is_loopback(address)) {
        "disable"
    } else {
        "verify-full"
    };
    match settings
        .value(&format!("{prefix}_TLS_MODE"), default_mode)
        .as_str()
    {
        "disable" => Ok(None),
        "verify-full" => Ok(Some(TlsConfig::verify_full(
            settings.required(&format!("{prefix}_TLS_ROOT_CERT"))?,
            settings.optional(&format!("{prefix}_TLS_SERVER_NAME")),
        ))),
        mode => Err(format!(
            "unsupported {prefix}_TLS_MODE {mode}; expected disable or verify-full"
        )
        .into()),
    }
}

fn source_addresses() -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let configured = env::var("LAKE_SOURCE_ADDRESSES")
        .unwrap_or_else(|_| value("LAKE_SOURCE_ADDRESS", "127.0.0.1:55434"));
    let addresses = configured
        .split(',')
        .map(str::trim)
        .filter(|address| !address.is_empty())
        .map(str::to_owned)
        .collect::<Vec<_>>();
    if addresses.is_empty() {
        return Err("LAKE_SOURCE_ADDRESSES must contain at least one endpoint".into());
    }
    Ok(addresses)
}

fn milliseconds(name: &str, default: &str) -> Result<Duration, Box<dyn std::error::Error>> {
    Ok(Duration::from_millis(value(name, default).parse()?))
}

fn required(name: &str) -> Result<String, Box<dyn std::error::Error>> {
    env::var(name).map_err(|_| format!("required environment variable {name} is not set").into())
}

fn value(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_owned())
}

fn field<'a>(
    row: &'a [Option<String>],
    index: usize,
    name: &str,
) -> Result<&'a str, Box<dyn std::error::Error>> {
    row.get(index)
        .and_then(Option::as_deref)
        .ok_or_else(|| format!("missing {name}").into())
}

fn binary_name(name: &str) -> String {
    format!("{name}{}", env::consts::EXE_SUFFIX)
}

fn require_binary(path: &Path) -> Result<(), Box<dyn std::error::Error>> {
    if !path.is_file() {
        return Err(format!("required worker binary {} does not exist", path.display()).into());
    }
    Ok(())
}

fn truncate(value: &str, maximum: usize) -> &str {
    if value.len() <= maximum {
        value
    } else {
        let mut boundary = maximum;
        while !value.is_char_boundary(boundary) {
            boundary -= 1;
        }
        &value[..boundary]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_rss_sample_reports_bytes_or_unknown() {
        assert_eq!(native_rss_bytes("VmHWM: 88 kB\nVmRSS: 42 kB"), Some(43008));
        for status in [
            "",
            "VmRSS: 2 MB",
            "VmRSS: -1 kB",
            "VmRSS: 9223372036854775807 kB",
        ] {
            assert_eq!(native_rss_bytes(status), None);
        }
    }

    #[test]
    fn experimental_or_unknown_mode_cannot_start_journal_workers() {
        assert!(validate_journal_publication_mode("journaled").is_ok());
        assert!(validate_journal_publication_mode("native").is_err());
        assert!(validate_journal_publication_mode("future-mode").is_err());
    }

    pub(super) fn expected_source() -> ExpectedSource {
        ExpectedSource {
            system_identifier: "123".into(),
            database_oid: 42,
            database_name: "application".into(),
            timeline: 1,
            staged_lsn: 0x100,
        }
    }

    pub(super) fn source_observation() -> SourceObservation {
        SourceObservation {
            system_identifier: "123".into(),
            database_oid: 42,
            timeline: 1,
            plugin: "pgoutput".into(),
            slot_type: "logical".into(),
            database: "application".into(),
            temporary: false,
            active: false,
            wal_status: Some("reserved".into()),
            invalidation_reason: None,
            conflicting: false,
            failover: false,
            confirmed_lsn: 0x100,
            current_lsn: 0x180,
        }
    }

    #[test]
    fn startup_lock_retries_only_explicit_contention() {
        for (retries, outcomes, expected, calls) in [
            (0, vec![Ok(false), Ok(true)], Ok(false), 1),
            (2, vec![Ok(false), Ok(true)], Ok(true), 2),
            (1, vec![Ok(false), Ok(false)], Ok(false), 2),
            (2, vec![Err("lost reply"), Ok(true)], Err("lost reply"), 1),
        ] {
            let mut attempts = 0;
            let result = startup_lock(
                || {
                    attempts += 1;
                    outcomes[attempts - 1]
                },
                std::iter::repeat_n(Duration::ZERO, retries),
            );
            assert_eq!((result, attempts), (expected, calls));
        }
    }

    #[test]
    fn retry_delay_is_exponential_and_capped() {
        let base = Duration::from_millis(100);
        let cap = Duration::from_millis(350);
        assert_eq!(retry_delay(base, cap, 0), Duration::from_millis(100));
        assert_eq!(retry_delay(base, cap, 1), Duration::from_millis(200));
        assert_eq!(retry_delay(base, cap, 2), cap);
    }

    #[test]
    fn transient_source_server_rejections_are_retried() {
        for code in ["08006", "53300", "57P01", "57P02", "57P03"] {
            let error = source_query_error(WireError::Server(format!(
                "S=FATAL C={code} M=source is temporarily unavailable"
            )));
            assert!(matches!(error, CycleError::Retry(_)), "SQLSTATE {code}");
        }
    }

    #[test]
    fn permanent_source_server_errors_remain_fatal() {
        for code in ["28000", "28P01", "42501", "55000"] {
            let error = source_query_error(WireError::Server(format!(
                "S=FATAL C={code} M=source configuration is invalid"
            )));
            assert!(matches!(error, CycleError::Fatal(_)), "SQLSTATE {code}");
        }
    }

    #[test]
    fn truncation_respects_utf8_boundaries() {
        assert_eq!(truncate("abé", 3), "ab");
        assert_eq!(truncate("short", 20), "short");
    }

    #[test]
    fn healthy_source_identity_and_slot_are_accepted() {
        assert!(validate_source(&expected_source(), &source_observation(), None).is_ok());
    }

    #[test]
    fn identity_loss_and_unsafe_slot_progress_are_rejected() {
        let mut observation = source_observation();
        observation.system_identifier = "456".into();
        assert!(
            validate_source(&expected_source(), &observation, None)
                .unwrap_err()
                .contains("identity mismatch")
        );

        let mut observation = source_observation();
        observation.wal_status = Some("lost".into());
        assert!(
            validate_source(&expected_source(), &observation, None)
                .unwrap_err()
                .contains("lost WAL")
        );

        let mut observation = source_observation();
        observation.confirmed_lsn = 0x101;
        assert!(
            validate_source(&expected_source(), &observation, None)
                .unwrap_err()
                .contains("ahead of durable staged")
        );
    }

    #[test]
    fn timeline_advance_requires_failover_slot_and_safe_ancestry() {
        let mut observation = source_observation();
        observation.timeline = 2;
        assert!(
            validate_source(&expected_source(), &observation, Some("1 0/200 promoted"))
                .unwrap_err()
                .contains("not failover-enabled")
        );

        observation.failover = true;
        assert!(
            validate_source(&expected_source(), &observation, Some("1 0/200 promoted")).is_ok()
        );
        assert!(
            validate_source(&expected_source(), &observation, Some("1 0/80 promoted"))
                .unwrap_err()
                .contains("before durable staged")
        );
    }
}

#[cfg(test)]
fn validate_source(
    expected: &ExpectedSource,
    observed: &SourceObservation,
    history: Option<&str>,
) -> Result<(), String> {
    validate_source_binding(expected, observed, history)?;
    if observed.active {
        return Err("replication slot is already active outside this worker cycle".into());
    }
    Ok(())
}
// Bound transient source-slot release races after wrapper restart.
// Identity/WAL validation always runs first; an active slot is never consumed.
struct SlotContention {
    first_busy: std::collections::BTreeMap<String, std::time::Instant>,
    budget: Duration,
}

impl SlotContention {
    fn new(budget: Duration) -> Self {
        Self {
            first_busy: std::collections::BTreeMap::new(),
            budget,
        }
    }

    fn observe(
        &mut self,
        address: &str,
        active: bool,
        now: std::time::Instant,
    ) -> Result<(), CycleError> {
        if !active {
            // A validated inactive endpoint is selected immediately; a healthy
            // cycle clears stale contention on alternative endpoints as well.
            self.first_busy.clear();
            return Ok(());
        }
        let first = *self.first_busy.entry(address.to_owned()).or_insert(now);
        let elapsed = now.saturating_duration_since(first);
        let message = format!(
            "source slot contention at {address}: slot is still active; refusing consumption ({}ms of {}ms budget)",
            elapsed.as_millis(),
            self.budget.as_millis()
        );
        if elapsed < self.budget {
            Err(CycleError::Retry(message))
        } else {
            Err(CycleError::Fatal(message))
        }
    }

    fn remaining(&self) -> Option<Duration> {
        self.first_busy
            .values()
            .map(|first| self.budget.saturating_sub(first.elapsed()))
            .min()
    }
}

#[cfg(test)]
mod contention_tests {
    use super::*;

    #[test]
    fn transient_contention_refuses_consumption_then_clears() {
        let now = std::time::Instant::now();
        let mut busy = SlotContention::new(Duration::from_secs(5));
        assert!(matches!(
            busy.observe("source", true, now),
            Err(CycleError::Retry(_))
        ));
        assert!(matches!(
            busy.observe("alternative", true, now),
            Err(CycleError::Retry(_))
        ));
        assert!(
            busy.observe("source", false, now + Duration::from_secs(1))
                .is_ok()
        );
        assert!(busy.first_busy.is_empty());
        assert!(matches!(
            busy.observe("source", true, now + Duration::from_secs(10)),
            Err(CycleError::Retry(_))
        ));
    }

    #[test]
    fn persistent_contention_expires_without_resetting_on_repeated_observations() {
        let now = std::time::Instant::now();
        let mut busy = SlotContention::new(Duration::from_secs(5));
        for seconds in [0, 1, 4] {
            assert!(matches!(
                busy.observe("source", true, now + Duration::from_secs(seconds)),
                Err(CycleError::Retry(_))
            ));
        }
        assert!(matches!(
            busy.observe("source", true, now + Duration::from_secs(5)),
            Err(CycleError::Fatal(_))
        ));
        assert!(matches!(
            busy.observe("source", true, now + Duration::from_secs(6)),
            Err(CycleError::Fatal(_))
        ));
    }

    #[test]
    fn unsafe_binding_is_fatal_even_when_slot_is_active() {
        let expected = tests::expected_source();
        let mut observed = tests::source_observation();
        observed.active = true;
        observed.system_identifier = "wrong".into();
        assert!(
            validate_source_binding(&expected, &observed, None)
                .unwrap_err()
                .contains("identity mismatch")
        );
        observed.system_identifier = expected.system_identifier.clone();
        observed.wal_status = Some("lost".into());
        assert!(validate_source_binding(&expected, &observed, None).is_err());
        observed.wal_status = Some("reserved".into());
        observed.confirmed_lsn = expected.staged_lsn + 1;
        assert!(
            validate_source_binding(&expected, &observed, None)
                .unwrap_err()
                .contains("ahead")
        );
    }
}
